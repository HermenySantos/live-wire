import type { IncomingMessage } from "node:http";
import { type RoomListener, RoomState, type RoomView, type Submission } from "@live-wire/server";
import type { Change, QueuedEvent, Snapshot } from "./messages.ts";

/** What the mirror has, for Redis to work out what is new. */
export interface Position {
  readonly epoch: string;
  readonly rev: number;
  readonly seq: number;
}

/**
 * This process's copy of one room in Redis. Published changes keep it up to date, and members are
 * served from it, so that a thousand of them rejoining costs Redis nothing.
 *
 * Redis pub/sub loses messages when a connection drops. The mirror notices by the `rev`, which has
 * no holes, and then reads what it lacks. It only ever moves forward, one change at a time.
 */
export class RoomMirror {
  readonly #state: RoomState;
  readonly #listener: RoomListener;
  readonly #read: (have: Position) => Promise<Snapshot>;
  readonly #onError: (error: unknown) => void;
  #rev = 0;
  #syncing: Promise<void> | undefined;
  /** Changes published during a sync. They may be newer than what it returns. */
  #waiting: Change[] = [];
  /** Who sent the queued events that came in through this process. */
  readonly #senders = new Map<string, IncomingMessage>();

  constructor(
    roomId: string,
    replayBufferSize: number,
    listener: RoomListener,
    read: (have: Position) => Promise<Snapshot>,
    onError: (error: unknown) => void,
  ) {
    // No room has an empty epoch, so the first sync gets everything.
    this.#state = new RoomState(roomId, "", replayBufferSize, listener);
    this.#listener = listener;
    this.#read = read;
    this.#onError = onError;
  }

  get view(): RoomView {
    return this.#state;
  }

  /** Catch up with Redis. Calls made during a sync share it. */
  sync(): Promise<void> {
    this.#syncing ??= this.#sync().finally(() => {
      this.#syncing = undefined;
    });
    return this.#syncing;
  }

  /** Catch up with everything up to now. A sync that is already running may be too old for that. */
  async refresh(): Promise<void> {
    await this.#syncing?.catch(() => {});
    await this.sync();
  }

  receive(change: Change): void {
    if (this.#syncing) this.#waiting.push(change);
    else if (!this.#apply(change)) {
      this.#waiting.push(change);
      this.sync().catch(this.#onError);
    }
  }

  /** Remember the sender, because a request cannot travel through Redis. */
  expect({ id, submittedBy }: Submission): void {
    if (submittedBy) this.#senders.set(id, submittedBy);
  }

  /** The submission was refused or got lost. */
  forget(id: string): void {
    this.#senders.delete(id);
  }

  async #sync(): Promise<void> {
    try {
      let complete = false;
      while (!complete) {
        const { epoch, seq } = this.#state;
        this.#load(await this.#read({ epoch, rev: this.#rev, seq }));
        // Every waiting change was made before the next read, so that read will include it.
        complete = this.#waiting.splice(0).every((change) => {
          // Left over from before the room was lost. If instead the room was lost just now, the
          // next change or the next renewal shows it.
          return change.epoch !== this.#state.epoch || this.#apply(change);
        });
      }
    } catch (error) {
      // The next change will show the hole again.
      this.#waiting = [];
      throw error;
    }
  }

  /** False if changes before this one are missing. */
  #apply(change: Change): boolean {
    if (change.epoch !== this.#state.epoch || change.rev > this.#rev + 1) return false;
    if (change.rev <= this.#rev) return true; // a sync was faster
    this.#rev = change.rev;
    if (change.kind === "event") this.#state.addEvent(change.event);
    else if (change.kind === "resolved") this.#state.resolve(change.name, change.decision);
    else this.#addPending({ id: change.name, rev: change.rev, event: change.event });
    return true;
  }

  #load({ epoch, rev, seq, events, queue }: Snapshot): void {
    const state = this.#state;
    if (epoch === state.epoch && rev === this.#rev) return;
    this.#rev = rev;
    if (epoch !== state.epoch || seq - events.length > state.seq) {
      // Another run of the room, or events that this process lacks are gone from Redis too.
      const pending = queue.map((queued) => this.#pendingFrom(queued));
      const isOpening = state.epoch === "";
      state.reset(epoch, seq, events, pending);
      if (!isOpening) this.#listener.onReset();
      return;
    }
    for (const event of events) state.addEvent(event);
    const waiting = new Set(queue.map(({ id }) => id));
    // Redis keeps no record of what was decided, so the senders of these are not told.
    for (const { id } of [...state.queue.after(0)]) if (!waiting.has(id)) state.resolve(id);
    for (const queued of queue) if (!state.queue.get(queued.id)) this.#addPending(queued);
  }

  #addPending(queued: QueuedEvent): void {
    const { submission, position } = this.#pendingFrom(queued);
    this.#state.addPending(submission, position);
  }

  #pendingFrom({ id, rev, event }: QueuedEvent) {
    const submittedBy = this.#senders.get(id) ?? this.#state.queue.get(id)?.submittedBy;
    this.#senders.delete(id);
    return { submission: { ...event, id, submittedBy }, position: rev };
  }
}
