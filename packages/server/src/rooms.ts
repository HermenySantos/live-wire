import { randomUUID } from "node:crypto";
import { ReplayBuffer } from "./replay-buffer.ts";

/**
 * In-memory room registry for a single process.
 *
 * Each room owns a monotonically increasing sequence counter. The counter is the
 * basis for per-room ordering and for replay on rejoin.
 */
export interface Room<C> {
  readonly id: string;
  /** Random per room object, so seqs from before a restart or expiry are recognized. */
  readonly epoch: string;
  readonly members: Set<C>;
  /** Last sequence number issued in this room. 0 means nothing has been sent yet. */
  seq: number;
  /** The room's last encoded event frames, for replay on rejoin. */
  readonly replay: ReplayBuffer;
}

export interface RoomRegistryOptions {
  /** Event frames each room keeps for replay. */
  readonly replayBufferSize: number;
  /** How long an emptied room keeps its seq and replay buffer, in milliseconds. */
  readonly graceMs: number;
}

export class RoomRegistry<C> {
  readonly #rooms = new Map<string, Room<C>>();
  /** Timers for rooms that emptied and are waiting out their grace period. */
  readonly #expiring = new Map<string, ReturnType<typeof setTimeout>>();
  readonly #options: RoomRegistryOptions;

  constructor(options: RoomRegistryOptions) {
    this.#options = options;
  }

  get(roomId: string): Room<C> | undefined {
    return this.#rooms.get(roomId);
  }

  join(roomId: string, client: C): Room<C> {
    const timer = this.#expiring.get(roomId);
    if (timer) {
      clearTimeout(timer);
      this.#expiring.delete(roomId);
    }
    let room = this.#rooms.get(roomId);
    if (!room) {
      const replay = new ReplayBuffer(this.#options.replayBufferSize);
      room = { id: roomId, epoch: randomUUID(), members: new Set(), seq: 0, replay };
      this.#rooms.set(roomId, room);
    }
    room.members.add(client);
    return room;
  }

  /**
   * Returns true if the client was a member. A room that empties keeps its seq and replay
   * buffer for the grace period, so a client rejoining after a network blip can catch up.
   */
  leave(roomId: string, client: C): boolean {
    const room = this.#rooms.get(roomId);
    if (!room) return false;
    const removed = room.members.delete(client);
    if (room.members.size === 0 && !this.#expiring.has(roomId)) {
      const timer = setTimeout(() => {
        this.#expiring.delete(roomId);
        this.#rooms.delete(roomId);
      }, this.#options.graceMs);
      timer.unref();
      this.#expiring.set(roomId, timer);
    }
    return removed;
  }

  /** Issue the next sequence number for a room. */
  nextSeq(room: Room<C>): number {
    room.seq += 1;
    return room.seq;
  }

  size(roomId: string): number {
    return this.#rooms.get(roomId)?.members.size ?? 0;
  }

  /** Rooms held in memory, including emptied rooms still in their grace period. */
  get roomCount(): number {
    return this.#rooms.size;
  }

  /** Drop every room and cancel pending grace timers. Call on shutdown. */
  clear(): void {
    for (const timer of this.#expiring.values()) clearTimeout(timer);
    this.#expiring.clear();
    this.#rooms.clear();
  }
}
