/**
 * How often one client may still do something. The bucket starts full and refills at a steady
 * rate, so a short burst passes and a longer one is held to that rate.
 */
export class TokenBucket {
  readonly #perSecond: number;
  readonly #capacity: number;
  readonly #nowMs: () => number;
  #left: number;
  #countedAt: number;

  /** `nowMs` must never go backwards, which rules out `Date.now`. */
  constructor(perSecond: number, capacity = perSecond, nowMs = () => performance.now()) {
    this.#perSecond = perSecond;
    this.#capacity = capacity;
    this.#nowMs = nowMs;
    this.#left = capacity;
    this.#countedAt = nowMs();
  }

  /** Use up one token. False if there is none left right now, and then nothing is used. */
  take(): boolean {
    this.#refill();
    if (this.#left < 1) return false;
    this.#left -= 1;
    return true;
  }

  /** Use up one token, even one that is still to come. Returns how long to wait for it, in ms. */
  reserve(): number {
    this.#refill();
    this.#left -= 1;
    return this.#left >= 0 ? 0 : (-this.#left * 1000) / this.#perSecond;
  }

  #refill(): void {
    const now = this.#nowMs();
    const regained = ((now - this.#countedAt) * this.#perSecond) / 1000;
    this.#left = Math.min(this.#capacity, this.#left + regained);
    this.#countedAt = now;
  }
}
