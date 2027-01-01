import { describe, expect, it } from "vitest";
import { EmitLimits } from "../src/emit-limits.ts";
import { encodeUsage, parseUsage } from "../src/usage.ts";

it("forgets a person only once their limits are full again", () => {
  let ms = 0;
  const limits = new EmitLimits(10, new Map([["question", 2]]), () => ms);
  const ask = () => limits.take({}, "ann", "question");
  expect([ask(), ask(), ask()]).toEqual([null, null, "minute"]);

  // Two questions took a minute's worth, which takes a minute to come back.
  ms = 59_999;
  limits.sweep();
  expect(limits.size).toBe(1);
  ms = 60_000;
  limits.sweep();
  expect(limits.size).toBe(0);
  expect([ask(), ask(), ask()]).toEqual([null, null, "minute"]);
});

it("keeps connections without a name apart, and does not remember them", () => {
  const limits = new EmitLimits(1, new Map(), () => 0);
  const [one, two] = [{}, {}];
  expect(limits.take(one, undefined, "note")).toBe(null);
  expect(limits.take(one, undefined, "note")).toBe("second");
  expect(limits.take(two, undefined, "note")).toBe(null);
  expect(limits.size).toBe(0);
});

describe("with other servers", () => {
  /** Two servers and a clock. `share` is what happens ten times per second. */
  function setup(perMinute = 3) {
    let ms = 0;
    const make = () => {
      const limits = new EmitLimits(100, new Map([["question", perMinute]]), () => ms);
      limits.isShared = true;
      const ask = (times: number, person = "ann", type = "question") =>
        Array.from({ length: times }, () => limits.take({}, person, type)).filter((r) => !r).length;
      return { limits, ask };
    };
    const [a, b] = [make(), make()];
    const share = () => {
      const [fromA, fromB] = [a, b].map(({ limits }) => encodeUsage(limits.takeUsage()));
      for (const message of fromA ?? []) b.limits.addUsage(parseUsage(message));
      for (const message of fromB ?? []) a.limits.addUsage(parseUsage(message));
      return [...(fromA ?? []), ...(fromB ?? [])].length;
    };
    return { a, b, share, wait: (forMs: number) => (ms += forMs) };
  }

  it("counts what a person used elsewhere, and nobody else's", () => {
    const { a, b, share } = setup();
    expect(a.ask(2)).toBe(2);
    share();
    expect(b.ask(5)).toBe(1);
    expect(b.ask(5, "bob")).toBe(3);
    expect(b.ask(1, "ann", "chat")).toBe(1);
  });

  it("makes up for what got through on both at once", () => {
    const { a, b, share, wait } = setup();
    expect([a.ask(9), b.ask(9)]).toEqual([3, 3]);
    share();
    // Six questions are two minutes' worth. Forgetting the person sooner would undo that.
    wait(60_000);
    a.limits.sweep();
    expect([a.ask(1), b.ask(1)]).toEqual([0, 0]);
    wait(20_001);
    expect(a.ask(9)).toBe(1);
    share();
    expect(b.ask(9)).toBe(0);
  });

  it("shares nothing about refused emits, or when there is nothing new", () => {
    const { a, share } = setup();
    a.ask(3);
    expect(share()).toBe(1);
    expect(share()).toBe(0);
    a.ask(97);
    share();
    expect(a.ask(50)).toBe(0);
    expect(share()).toBe(0);
  });

  it("does not remember what a server that runs alone would have shared", () => {
    const limits = new EmitLimits(10, new Map());
    limits.take({}, "ann", "chat");
    expect(limits.takeUsage().size).toBe(0);
  });
});

it("splits usage into messages that a broker accepts", () => {
  const people = new Map(
    Array.from({ length: 5000 }, (_, i) => [
      `${i}-${"é".repeat(100)}`,
      { total: i, byType: new Map([["question", 1]]) },
    ]),
  );
  const messages = encodeUsage(people);
  expect(messages.length).toBeGreaterThan(1);
  for (const message of messages) expect(Buffer.byteLength(message)).toBeLessThan(1024 * 1024);
  expect(new Map(messages.flatMap((message) => [...parseUsage(message)]))).toEqual(people);
  expect(() => parseUsage('[["ann",-5,[]]]')).toThrow();
});
