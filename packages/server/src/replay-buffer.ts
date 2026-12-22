/** A room's last `capacity` encoded event frames, kept for replay on rejoin. */
export class ReplayBuffer {
  readonly #capacity: number;
  readonly #frames: string[] = [];
  /** When each frame was sequenced, in the same slots as `#frames`. */
  readonly #times: number[] = [];
  /** Once the buffer is full, the slot of the oldest frame, which the next push overwrites. */
  #next = 0;
  #lastSeq: number;

  /** `lastSeq` is the seq before the first frame that will be pushed. */
  constructor(capacity: number, lastSeq = 0) {
    if (!Number.isInteger(capacity) || capacity < 1) {
      throw new RangeError(`Replay buffer capacity must be a positive integer, got ${capacity}`);
    }
    this.#capacity = capacity;
    this.#lastSeq = lastSeq;
  }

  get size(): number {
    return this.#frames.length;
  }

  /** Seq of the newest frame pushed, or the one that the buffer started after. */
  get lastSeq(): number {
    return this.#lastSeq;
  }

  /** Seq of the oldest frame held, or undefined while empty. */
  get oldestSeq(): number | undefined {
    return this.size === 0 ? undefined : this.#lastSeq - this.size + 1;
  }

  /** Store the frame for `seq`, issued at `ts`. Seqs must arrive in order with no gaps. */
  push(seq: number, frame: string, ts: number): void {
    if (this.#frames.length < this.#capacity) {
      this.#frames.push(frame);
      this.#times.push(ts);
    } else {
      this.#frames[this.#next] = frame;
      this.#times[this.#next] = ts;
      this.#next = (this.#next + 1) % this.#capacity;
    }
    this.#lastSeq = seq;
  }

  /** The frame for `seq`, or undefined if it was evicted or not issued yet. */
  get(seq: number): string | undefined {
    const slot = this.#slot(seq);
    return slot === undefined ? undefined : this.#frames[slot];
  }

  /** When the frame for `seq` was issued, or undefined if it is not held. */
  timeOf(seq: number): number | undefined {
    const slot = this.#slot(seq);
    return slot === undefined ? undefined : this.#times[slot];
  }

  #slot(seq: number): number | undefined {
    const oldestSeq = this.oldestSeq;
    if (oldestSeq === undefined || seq < oldestSeq || seq > this.#lastSeq) return undefined;
    // Until the buffer is full, #next is 0 and the oldest frame is in slot 0.
    return (this.#next + seq - oldestSeq) % this.size;
  }

  /**
   * True if every frame after `seq` is still held, including when there are none because
   * the client is caught up. False if some were evicted, or `seq` is ahead of the room.
   */
  canReplayAfter(seq: number): boolean {
    const missed = this.#lastSeq - seq;
    return missed >= 0 && missed <= this.size;
  }
}
