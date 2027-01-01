import { TokenBucket } from "./token-bucket.ts";
import type { Usage } from "./usage.ts";

/** What one connection, or one person on several of them, may still emit. */
class Allowance {
  readonly all: TokenBucket;
  readonly byType = new Map<string, TokenBucket>();

  constructor(perSecond: number, perMinute: ReadonlyMap<string, number>, nowMs: () => number) {
    this.all = new TokenBucket(perSecond, perSecond, nowMs);
    for (const [type, limit] of perMinute) {
      this.byType.set(type, new TokenBucket(limit / 60, limit, nowMs));
    }
  }

  get isFull(): boolean {
    return this.all.isFull && [...this.byType.values()].every((bucket) => bucket.isFull);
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
  /** What people used since the last `takeUsage`. */
  #used = new Map<string, Usage>();
  /** Set this to tell other servers, and then call `takeUsage` regularly. */
  isShared = false;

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
    if (!allowance.all.take()) return "second";
    const isOfType = allowance.byType.get(type)?.take();
    if (person && this.isShared) {
      const used = this.#used.get(person) ?? { total: 0, byType: new Map() };
      this.#used.set(person, used);
      used.total += 1;
      if (isOfType) used.byType.set(type, (used.byType.get(type) ?? 0) + 1);
    }
    return isOfType === false ? "minute" : null;
  }

  /** What people used here since the last call. What was refused used nothing. */
  takeUsage(): ReadonlyMap<string, Usage> {
    const used = this.#used;
    if (used.size > 0) this.#used = new Map();
    return used;
  }

  /**
   * Count what people used on another server. It may be more than they had left, if they used
   * several servers in the same moment. They then wait until they have made up for it.
   */
  addUsage(people: ReadonlyMap<string, Usage>): void {
    for (const [person, { total, byType }] of people) {
      const allowance = this.#allowance({}, person);
      allowance.all.spend(total);
      for (const [type, count] of byType) allowance.byType.get(type)?.spend(count);
    }
  }

  /** Forget people whose limits are full again. A new allowance is the same as theirs. */
  sweep(): void {
    for (const [person, allowance] of this.#people) {
      if (allowance.isFull) this.#people.delete(person);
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
