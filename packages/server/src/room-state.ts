import { encode, type ModerationDecision, PROTOCOL_VERSION } from "@live-wire/core";
import type { AcceptedEvent, RoomListener, RoomView, Submission } from "./adapter.ts";
import { ModerationQueue, type PendingItem } from "./moderation-queue.ts";
import { ReplayBuffer } from "./replay-buffer.ts";

/** A `RoomView` that an adapter can change. Each single change is passed on to the listener. */
export class RoomState implements RoomView {
  readonly id: string;
  readonly #replayBufferSize: number;
  readonly #listener: RoomListener;
  #epoch: string;
  #replay: ReplayBuffer;
  #queue: ModerationQueue;

  constructor(id: string, epoch: string, replayBufferSize: number, listener: RoomListener) {
    this.id = id;
    this.#epoch = epoch;
    this.#replayBufferSize = replayBufferSize;
    this.#listener = listener;
    this.#replay = new ReplayBuffer(replayBufferSize);
    this.#queue = new ModerationQueue(id);
  }

  get epoch(): string {
    return this.#epoch;
  }

  get seq(): number {
    return this.#replay.lastSeq;
  }

  get replay(): ReplayBuffer {
    return this.#replay;
  }

  get queue(): ModerationQueue {
    return this.#queue;
  }

  /** Give the event the next seq. */
  addEvent(event: AcceptedEvent): number {
    const sequenced = this.#store(event);
    this.#listener.onEvent(sequenced);
    return sequenced.seq;
  }

  /** Positions must increase. */
  addPending(submission: Submission, position: number): void {
    this.#queue.add(submission, position);
    this.#listener.onPending();
  }

  /**
   * Take an event out of the queue. Undefined if it is not there. Without a decision, its sender
   * does not hear about it.
   */
  resolve(id: string, decision?: ModerationDecision): PendingItem | undefined {
    const item = this.#queue.take(id);
    if (item) this.#listener.onResolved(item, decision);
    return item;
  }

  /**
   * Start over from a snapshot. `events` are the newest ones, and end with the one at `seq`. The
   * listener is not told: call `onReset` yourself, unless the room is only being opened.
   */
  reset(
    epoch: string,
    seq: number,
    events: readonly AcceptedEvent[],
    pending: readonly { readonly submission: Submission; readonly position: number }[],
  ): void {
    this.#epoch = epoch;
    this.#replay = new ReplayBuffer(this.#replayBufferSize, seq - events.length);
    this.#queue = new ModerationQueue(this.id);
    for (const event of events) this.#store(event);
    for (const { submission, position } of pending) this.#queue.add(submission, position);
  }

  #store({ type, data, ts }: AcceptedEvent) {
    const seq = this.seq + 1;
    const roomId = this.id;
    const frame = encode({ v: PROTOCOL_VERSION, kind: "event", roomId, seq, ts, type, data });
    this.#replay.push(seq, frame, ts);
    return { seq, type, frame };
  }
}
