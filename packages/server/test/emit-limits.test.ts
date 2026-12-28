import { expect, it } from "vitest";
import { EmitLimits } from "../src/emit-limits.ts";

it("forgets a person only once their limits are full again", () => {
  let ms = 0;
  const limits = new EmitLimits(10, new Map([["question", 2]]), () => ms);
  const ask = () => limits.take({}, "ann", "question");
  expect([ask(), ask(), ask()]).toEqual([null, null, "minute"]);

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
