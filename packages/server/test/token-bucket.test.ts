import { describe, expect, it } from "vitest";
import { TokenBucket } from "../src/token-bucket.ts";

function setup(perSecond: number, capacity?: number) {
  let ms = 5000;
  const bucket = new TokenBucket(perSecond, capacity, () => ms);
  const taken = (tries: number) =>
    Array.from({ length: tries }, () => bucket.take()).filter(Boolean).length;
  return { bucket, taken, wait: (forMs: number) => (ms += forMs) };
}

describe("TokenBucket", () => {
  it("allows one second's worth at once, then the steady rate", () => {
    const { taken, wait } = setup(10);
    expect(taken(50)).toBe(10);
    wait(99);
    expect(taken(1)).toBe(0);
    wait(1);
    expect(taken(5)).toBe(1);
    wait(500);
    expect(taken(50)).toBe(5);
  });

  it("does not save up more than its capacity", () => {
    const { taken, wait } = setup(10);
    taken(50);
    wait(60_000);
    expect(taken(50)).toBe(10);
  });

  it("can hold more than one second's worth", () => {
    const { taken, wait } = setup(10, 32);
    expect(taken(50)).toBe(32);
    wait(1000);
    expect(taken(50)).toBe(10);
  });

  it("says how long to wait for a token that is still to come", () => {
    const { bucket, wait } = setup(10, 2);
    expect([bucket.reserve(), bucket.reserve(), bucket.reserve()]).toEqual([0, 0, 100]);
    wait(100);
    expect(bucket.reserve()).toBe(100);
    wait(150);
    expect(bucket.reserve()).toBe(50);
  });
});
