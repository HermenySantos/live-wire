import { TokenBucket } from "./token-bucket.ts";

const MINUTE_MS = 60_000;

/** What one connection, or one person on several of them, may still emit. */
class Allowance {
  readonly all: TokenBucket;
  readonly byType = new Map<string, TokenBucket>();
  usedAt = 0;

  constructor(perSecond: number, perMinute: ReadonlyMap<string, number>, nowMs: () => number) {
    this.all = new TokenBucket(perSecond, perSecond, nowMs);
    for (const [type, limit] of perMinute) {
      this.byType.set(type, new TokenBucket(limit / 60, limit, nowMs));
    }
  }
}

/**
 * Counts emits per second, and per minute for some event types. Connections that name the same
 * person share one allowance, which outlives them: reconnecting does not bring a new one.
 */
export class EmitLimits {
  readonly #perSecond: number;
  readonly #perMinute: ReadonlyMap<string, number>;
  readonly #nowMs: () => number;
  readonly #people = new Map<string, Allowance>();
  readonly #connections = new WeakMap<object, Allowance>();

  /** `nowMs` must never go backwards, which rules out `Date.now`. */
  constructor(
    perSecond: number,
    perMinute: ReadonlyMap<string, number>,
    nowMs = () => performance.now(),
  ) {
    this.#perSecond = perSecond;
    this.#perMinute = perMinute;
    this.#nowMs = nowMs;
  }

  /** How many people are remembered. */
  get size(): number {
    return this.#people.size;
  }

  /** Use up one emit. Answers which limit is in the way, if any. */
  take(connection: object, person: string | undefined, type: string): "second" | "minute" | null {
    const allowance = this.#allowance(connection, person);
    allowance.usedAt = this.#nowMs();
    if (!allowance.all.take()) return "second";
    return allowance.byType.get(type)?.take() === false ? "minute" : null;
  }

  /** Forget people who sent nothing for a minute. By then a new allowance is the same as theirs. */
  sweep(): void {
    const before = this.#nowMs() - MINUTE_MS;
    for (const [person, { usedAt }] of this.#people) {
      if (usedAt <= before) this.#people.delete(person);
    }
  }

  #allowance(connection: object, person: string | undefined): Allowance {
    const found = person ? this.#people.get(person) : this.#connections.get(connection);
    if (found) return found;
    const allowance = new Allowance(this.#perSecond, this.#perMinute, this.#nowMs);
    if (person) this.#people.set(person, allowance);
    else this.#connections.set(connection, allowance);
    return allowance;
  }
}
