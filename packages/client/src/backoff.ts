export interface BackoffOptions {
  /** Longest wait before the first retry, in ms. The window doubles on each attempt. */
  readonly baseDelayMs: number;
  /** Upper bound on the wait before any retry, in ms. */
  readonly maxDelayMs: number;
}

/**
 * Exponential backoff with full jitter: a random wait between zero and a window that
 * doubles on each attempt (starting at 1) up to a cap. Using the whole window, rather than
 * a fixed delay plus some noise, spreads a crowd that dropped together as evenly as possible.
 */
export function backoffDelay(
  attempt: number,
  { baseDelayMs, maxDelayMs }: BackoffOptions,
  random: () => number = Math.random,
): number {
  return Math.round(random() * Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1)));
}
