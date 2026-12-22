// TODO(replay, week 8): also evict frames older than 60 seconds if the load test's rejoin
// gaps show that a count bound alone keeps stale frames around.

/** A room's last `capacity` encoded event frames, kept for replay on rejoin. */
export class ReplayBuffer {
  readonly #capacity: number;
  readonly #frames: string[] = [];
  /** Once the buffer is full, the slot of the oldest frame, which the next push overwrites. */
  #next = 0;
  #lastSeq = 0;

  constructor(capacity: number) {
    if (!Number.isInteger(capacity) || capacity < 1) {
      throw new RangeError(`Replay buffer capacity must be a positive integer, got ${capacity}`);
    }
    this.#capacity = capacity;
  }

  get size(): number {
    return this.#frames.length;
  }

  /** Seq of the oldest frame held, or undefined while empty. */
  get oldestSeq(): number | undefined {
    return this.size === 0 ? undefined : this.#lastSeq - this.size + 1;
  }

  /** Store the frame for `seq`. Seqs must arrive in order with no gaps. */
  push(seq: number, frame: string): void {
    if (this.#frames.length < this.#capacity) {
      this.#frames.push(frame);
    } else {
      this.#frames[this.#next] = frame;
      this.#next = (this.#next + 1) % this.#capacity;
    }
    this.#lastSeq = seq;
  }

  /** The frame for `seq`, or undefined if it was evicted or not issued yet. */
  get(seq: number): string | undefined {
    const oldestSeq = this.oldestSeq;
    if (oldestSeq === undefined || seq < oldestSeq || seq > this.#lastSeq) return undefined;
    // Until the buffer is full, #next is 0 and the oldest frame is in slot 0.
    return this.#frames[(this.#next + seq - oldestSeq) % this.size];
  }

  /**
   * True if every frame after `seq` is still held, including when there are none because
   * the client is caught up. False if some were evicted, or `seq` is ahead of the room.
   */
  canReplayAfter(seq: number): boolean {
    const missed = this.#lastSeq - seq;
    return missed >= 0 && missed <= this.size;
  }

  /**
   * The frames after `sinceSeq`, oldest first. `[]` means the client is caught up.
   * `undefined` means they cannot all be replayed: some were evicted, or `sinceSeq` is
   * ahead of the room.
   */
  since(sinceSeq: number): string[] | undefined {
    const missed = this.#lastSeq - sinceSeq;
    if (missed < 0 || missed > this.size) return undefined;
    if (missed === 0) return [];
    const oldestFirst = [...this.#frames.slice(this.#next), ...this.#frames.slice(0, this.#next)];
    return oldestFirst.slice(-missed);
  }
}
