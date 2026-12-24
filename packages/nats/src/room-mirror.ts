import type { IncomingMessage } from "node:http";
import type { ModerationDecision } from "@live-wire/core";
import {
  type AcceptedEvent,
  type RoomListener,
  RoomState,
  type RoomView,
  type Submission,
} from "@live-wire/server";
import type { Change, EventChange, QueueChange } from "./messages.ts";

/** What the mirror has, to work out what is new. The epoch is empty before the first sync. */
export interface Position {
  readonly epoch: string;
  /** Place in the event stream, which is the room's seq. */
  readonly seq: number;
  /** Place in the queue stream. */
  readonly queueRev: number;
}

export interface Snapshot extends Position {
  /** The stored events after the `seq` that the mirror had, ending with the one at `seq`. */
  readonly events: readonly EventChange[];
  /** The last status of everything in the queue stream. Undefined if nothing is new there. */
  readonly queue: readonly QueueChange[] | undefined;
}

interface Submitted {
  readonly submittedBy: IncomingMessage | undefined;
  /** Its place in the queue stream, once NATS has told us. */
  rev: number | undefined;
}

interface Approval {
  readonly event: AcceptedEvent;
  /** When this process learned of it. */
  readonly since: number;
}

/**
 * This process's copy of one room in NATS. Published changes keep it up to date, and members are
 * served from it, so that a thousand of them rejoining costs NATS nothing.
 *
 * A plain NATS subscription loses messages when a connection drops. The mirror notices, because
 * each stream numbers its messages without holes, and then reads what it lacks. It only ever moves
 * forward, one change at a time.
 */
export class RoomMirror {
  readonly #state: RoomState;
  readonly #listener: RoomListener;
  readonly #read: (have: Position) => Promise<Snapshot>;
  readonly #onError: (error: unknown) => void;
  #queueRev = 0;
  #syncing: Promise<void> | undefined;
  /** Changes published during a sync. They may be newer than what it returns. */
  #waiting: { readonly epoch: string; readonly change: Change }[] = [];
  /** Submissions from this process that have not come back from NATS yet, with their sender. */
  readonly #submitted = new Map<string, Submitted>();
  /** Decisions from this process that have not come back from NATS yet. */
  readonly #decided = new Set<string>();
  /** Approved, but not known to be published. */
  readonly #approved = new Map<string, Approval>();

  constructor(
    roomId: string,
    replayBufferSize: number,
    listener: RoomListener,
    read: (have: Position) => Promise<Snapshot>,
    onError: (error: unknown) => void,
  ) {
    this.#state = new RoomState(roomId, "", replayBufferSize, listener);
    this.#listener = listener;
    this.#read = read;
    this.#onError = onError;
  }

  get view(): RoomView {
    return this.#state;
  }

  /** Events that wait for a decision, counting what this process has sent but not heard back. */
  get waitingForDecision(): number {
    return this.#state.queue.size + this.#submitted.size - this.#decided.size;
  }

  /** Catch up with NATS. Calls made during a sync share it. */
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

  receive(epoch: string, change: Change): void {
    if (this.#syncing) this.#waiting.push({ epoch, change });
    else if (!this.#apply(epoch, change)) {
      this.#waiting.push({ epoch, change });
      this.sync().catch(this.#onError);
    }
  }

  /** Remember the sender, because a request cannot travel through NATS. */
  submitting({ id, submittedBy }: Submission): void {
    this.#submitted.set(id, { submittedBy, rev: undefined });
  }

  /** NATS has stored the submission. The change itself may arrive before or after this. */
  stored(id: string, rev: number): void {
    const submitted = this.#submitted.get(id);
    if (submitted) submitted.rev = rev;
    this.#forgetHeard();
  }

  /** The submission was refused or got lost. */
  forget(id: string): void {
    this.#submitted.delete(id);
  }

  /** This process has decided on an event, so it does not count for the limit any more. */
  decided(id: string): void {
    if (this.#state.queue.get(id)) this.#decided.add(id);
  }

  /** Approvals that should have led to an event by now. The process that made them may be gone. */
  *unpublished(olderThanMs: number): Generator<[id: string, event: AcceptedEvent]> {
    const before = Date.now() - olderThanMs;
    for (const [id, { event, since }] of this.#approved) if (since <= before) yield [id, event];
  }

  async #sync(): Promise<void> {
    try {
      let complete = false;
      while (!complete) {
        const { epoch, seq } = this.#state;
        this.#load(await this.#read({ epoch, seq, queueRev: this.#queueRev }));
        // Every waiting change was made before the next read, so that read will include it.
        complete = this.#waiting.splice(0).every(({ epoch, change }) => {
          // Left over from before the room was lost. If instead the room was lost just now, the
          // next change or the next renewal shows it.
          return epoch !== this.#state.epoch || this.#apply(epoch, change);
        });
      }
    } catch (error) {
      // The next change will show the hole again.
      this.#waiting = [];
      throw error;
    }
  }

  /** False if changes before this one are missing. */
  #apply(epoch: string, change: Change): boolean {
    if (epoch !== this.#state.epoch) return false;
    const last = change.log === "events" ? this.#state.seq : this.#queueRev;
    if (change.rev <= last) return true; // a sync was faster
    if (change.rev > last + 1) return false;
    if (change.log === "events") this.#addEvent(change);
    else {
      this.#queueRev = change.rev;
      this.#applyStatus(change);
    }
    return true;
  }

  #load({ epoch, seq, events, queueRev, queue }: Snapshot): void {
    const state = this.#state;
    if (epoch !== state.epoch || seq - events.length > state.seq) {
      // Another run of the room, or events that this process lacks are gone from NATS too.
      const isSameRun = epoch === state.epoch;
      this.#restart(epoch, seq, events, queue ?? (isSameRun ? this.#stillPending() : []));
      this.#queueRev = queueRev;
      this.#forgetHeard();
      return;
    }
    for (const change of events) if (change.rev > state.seq) this.#addEvent(change);
    if (!queue) return;
    this.#queueRev = queueRev;
    // A closed event is deleted after a while, so what is not listed is closed too.
    const open = new Set(queue.flatMap(({ id, status }) => (status === "closed" ? [] : [id])));
    // The events above included every approved one, so what is closed and still here was rejected.
    for (const { id } of [...state.queue.after(0)]) {
      if (!open.has(id)) this.#resolve(id, "rejected");
    }
    for (const id of [...this.#approved.keys()]) if (!open.has(id)) this.#approved.delete(id);
    for (const change of queue) this.#applyStatus(change);
    this.#forgetHeard();
  }

  /** A submission that was decided while this process was not listening never shows up here. */
  #forgetHeard(): void {
    for (const [id, { rev }] of this.#submitted) {
      if (rev !== undefined && rev <= this.#queueRev) this.#submitted.delete(id);
    }
  }

  #restart(
    epoch: string,
    seq: number,
    events: readonly EventChange[],
    queue: readonly QueueChange[],
  ): void {
    const isOpening = this.#state.epoch === "";
    const pending = queue.flatMap((change) =>
      change.status === "pending" && change.event ? [this.#pendingFrom(change, change.event)] : [],
    );
    this.#approved.clear();
    for (const change of queue) if (change.status === "approved") this.#applyStatus(change);
    this.#decided.clear();
    const accepted = events.map(({ event }) => event);
    this.#state.reset(epoch, seq, accepted, pending);
    if (!isOpening) this.#listener.onReset();
  }

  /** The queue as it is here, for a mirror that fell behind on events only. */
  #stillPending(): QueueChange[] {
    return [...this.#state.queue.after(0)].map((item) => ({
      log: "queue",
      rev: item.position,
      id: item.id,
      status: this.#approved.has(item.id) ? "approved" : "pending",
      event: item,
    }));
  }

  #addEvent({ event, item }: EventChange): void {
    this.#state.addEvent(event);
    if (item) this.#resolve(item, "approved");
  }

  #applyStatus(change: QueueChange): void {
    const { id, status, event } = change;
    if (status === "closed" || !event) {
      this.#resolve(id, this.#approved.delete(id) ? "approved" : "rejected");
    } else if (status === "approved") {
      // It leaves the queue when the event arrives, so that nobody sees it in neither place.
      if (!this.#approved.has(id)) this.#approved.set(id, { event, since: Date.now() });
    } else if (!this.#state.queue.get(id)) {
      const { submission, position } = this.#pendingFrom(change, event);
      this.#state.addPending(submission, position);
    }
  }

  #resolve(id: string, decision: ModerationDecision): void {
    this.#decided.delete(id);
    this.#state.resolve(id, decision);
  }

  #pendingFrom({ id, rev }: QueueChange, event: AcceptedEvent) {
    const submittedBy =
      this.#submitted.get(id)?.submittedBy ?? this.#state.queue.get(id)?.submittedBy;
    this.#submitted.delete(id);
    return { submission: { ...event, id, submittedBy }, position: rev };
  }
}
