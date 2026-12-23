/**
 * How many events one connection may still emit: a token bucket that holds one second's worth.
 * A short burst passes, and a longer one is held to the steady rate.
 */
export class EmitLimit {
  readonly #perSecond: number;
  readonly #nowMs: () => number;
  #left: number;
  #countedAt: number;

  /** `nowMs` must never go backwards, which rules out `Date.now`. */
  constructor(perSecond: number, nowMs: () => number = () => performance.now()) {
    this.#perSecond = perSecond;
    this.#nowMs = nowMs;
    this.#left = perSecond;
    this.#countedAt = nowMs();
  }

  /** Use up one emit. False if there is none left right now. */
  take(): boolean {
    const now = this.#nowMs();
    const regained = ((now - this.#countedAt) * this.#perSecond) / 1000;
    this.#left = Math.min(this.#perSecond, this.#left + regained);
    this.#countedAt = now;
    if (this.#left < 1) return false;
    this.#left -= 1;
    return true;
  }
}
