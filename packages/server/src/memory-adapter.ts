import { randomUUID } from "node:crypto";
import type {
  AcceptedEvent,
  Adapter,
  AdapterContext,
  RoomListener,
  RoomView,
  Submission,
} from "./adapter.ts";
import type { PendingItem } from "./moderation-queue.ts";
import { RoomState } from "./room-state.ts";

interface MemoryRoom {
  readonly state: RoomState;
  /** Whom to tell about changes. Undefined while nobody is in the room. */
  listener: RoomListener | undefined;
  /** Where the next queued event goes. */
  lastPosition: number;
  /** Set while the room waits out its grace period. */
  expiry: ReturnType<typeof setTimeout> | undefined;
}

/**
 * Keeps rooms in this process, for a server that runs alone. Every method does its work before
 * it returns, so members have been sent an event by the time `append` hands back its promise.
 */
export class MemoryAdapter implements Adapter {
  readonly peers = undefined;
  readonly #context: AdapterContext;
  readonly #rooms = new Map<string, MemoryRoom>();

  constructor(context: AdapterContext) {
    this.#context = context;
  }

  async open(roomId: string, listener: RoomListener): Promise<RoomView> {
    const room = this.#rooms.get(roomId) ?? this.#create(roomId);
    clearTimeout(room.expiry);
    room.expiry = undefined;
    room.listener = listener;
    return room.state;
  }

  /** The room keeps its seq, replay buffer and queue for the grace period. */
  release(roomId: string): void {
    const room = this.#rooms.get(roomId);
    if (!room) return;
    room.listener = undefined;
    room.expiry = setTimeout(() => this.#rooms.delete(roomId), this.#context.roomGraceMs);
    room.expiry.unref();
  }

  async refresh(): Promise<void> {}

  async append(roomId: string, event: AcceptedEvent): Promise<number> {
    return this.#rooms.get(roomId)?.state.addEvent(event) ?? 0;
  }

  async submit(roomId: string, submission: Submission): Promise<"queued" | "full"> {
    const room = this.#rooms.get(roomId);
    if (!room) throw new Error(`Room "${roomId}" is not open`);
    if (room.state.queue.size >= this.#context.maxPendingPerRoom) return "full";
    room.lastPosition += 1;
    room.state.addPending(submission, room.lastPosition);
    return "queued";
  }

  async approve(roomId: string, item: PendingItem, ts: number): Promise<number | undefined> {
    const state = this.#rooms.get(roomId)?.state;
    if (!state?.queue.get(item.id)) return undefined;
    const seq = state.addEvent({ type: item.type, data: item.data, ts });
    state.resolve(item.id, "approved");
    return seq;
  }

  async reject(roomId: string, item: PendingItem): Promise<boolean> {
    return this.#rooms.get(roomId)?.state.resolve(item.id, "rejected") !== undefined;
  }

  async close(): Promise<void> {
    for (const { expiry } of this.#rooms.values()) clearTimeout(expiry);
    this.#rooms.clear();
  }

  #create(roomId: string): MemoryRoom {
    const listener: RoomListener = {
      onEvent: (event) => room.listener?.onEvent(event),
      onPending: () => room.listener?.onPending(),
      onResolved: (item, decision) => room.listener?.onResolved(item, decision),
      onReset: () => room.listener?.onReset(),
    };
    const { replayBufferSize } = this.#context;
    const state = new RoomState(roomId, randomUUID(), replayBufferSize, listener);
    const room: MemoryRoom = { state, listener: undefined, lastPosition: 0, expiry: undefined };
    this.#rooms.set(roomId, room);
    return room;
  }
}
