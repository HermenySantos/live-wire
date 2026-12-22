import { describe, expect, it } from "vitest";
import { Samples, summarize } from "../src/stats.ts";

describe("summarize", () => {
  it("finds exact percentiles over the samples of every process together", () => {
    const upTo100 = Array.from({ length: 100 }, (_, i) => i + 1);
    const parts = [upTo100.filter((n) => n % 3 === 0), upTo100.filter((n) => n % 3 !== 0)];
    const summary = summarize(parts.map((part) => Float64Array.from(part)));
    expect(summary).toEqual({ count: 100, p50: 50, p95: 95, p99: 99, max: 100 });
  });

  it("gives the only sample for every percentile, and NaN without samples", () => {
    expect(summarize([Float64Array.of(7)])).toEqual({ count: 1, p50: 7, p95: 7, p99: 7, max: 7 });
    expect(summarize([])).toEqual({
      count: 0,
      p50: Number.NaN,
      p95: Number.NaN,
      p99: Number.NaN,
      max: Number.NaN,
    });
  });
});

describe("Samples", () => {
  it("keeps every value past its first allocation and starts over after take", () => {
    const samples = new Samples();
    for (let i = 0; i < 5000; i++) samples.add(i);
    const taken = samples.take();
    expect(taken.length).toBe(5000);
    expect(taken[4999]).toBe(4999);
    expect(samples.take().length).toBe(0);
  });
});
