import { describe, expect, it } from "vitest";
import { backoffDelay } from "../src/backoff.ts";

describe("backoffDelay", () => {
  const options = { baseDelayMs: 1000, maxDelayMs: 10_000 };
  const top = (attempt: number) => backoffDelay(attempt, options, () => 1);

  it("doubles the window on each attempt up to the cap", () => {
    expect([1, 2, 3, 4, 5, 6].map(top)).toEqual([1000, 2000, 4000, 8000, 10_000, 10_000]);
  });

  it("stays at the cap after thousands of attempts", () => {
    expect(top(5000)).toBe(10_000);
  });

  it("picks anywhere from zero to the window", () => {
    expect(backoffDelay(3, options, () => 0)).toBe(0);
    expect(backoffDelay(3, options, () => 0.25)).toBe(1000);
  });
});
