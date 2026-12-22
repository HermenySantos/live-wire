import { describe, expect, expectTypeOf, it } from "vitest";
import { z } from "zod";
import { defineEvents, type EventData, MAX_PAYLOAD_DEPTH } from "../src/index.ts";

const events = defineEvents({
  vote: z.object({ optionId: z.string().min(1) }),
  tally: z.object({ counts: z.record(z.string(), z.number().int().nonnegative()) }),
});

describe("defineEvents", () => {
  it("lists event names", () => {
    expect(events.names).toEqual(["vote", "tally"]);
    expect(events.has("vote")).toBe(true);
    expect(events.has("nope")).toBe(false);
    expect(events.has("toString")).toBe(false);
  });

  it("accepts a valid payload", () => {
    expect(events.parse("vote", { optionId: "a" })).toEqual({ ok: true, data: { optionId: "a" } });
  });

  it("rejects an invalid payload with a message", () => {
    const result = events.parse("vote", { optionId: "" });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.message).toMatch(/optionId|too_small|>=1/);
  });

  it("limits how deep a payload may nest, whatever the schema allows", () => {
    const { parse } = defineEvents({ note: z.unknown() });
    const nested = (levels: number): unknown => (levels === 0 ? 1 : { child: nested(levels - 1) });
    expect(parse("note", nested(MAX_PAYLOAD_DEPTH)).ok).toBe(true);
    expect(parse("note", nested(MAX_PAYLOAD_DEPTH + 1)).ok).toBe(false);
  });

  it("keeps the message short however many issues there are", () => {
    const counts = Object.fromEntries(Array.from({ length: 5000 }, (_, i) => [`k${i}`, "bad"]));
    const result = events.parse("tally", { counts });
    if (result.ok) throw new Error("expected a refusal");
    expect(result.message).toMatch(/^counts\.k0: .*\(and 4997 more\)$/);
    expect(result.message.length).toBeLessThan(350);
  });

  it("rejects an event name that no frame could carry", () => {
    expect(() => defineEvents({ "": z.string() })).toThrow(/event name/);
    expect(() => defineEvents({ ["n".repeat(65)]: z.string() })).toThrow(/event name/);
  });

  it("rejects an empty event map", () => {
    expect(() => defineEvents({})).toThrow(/at least one event/);
  });

  it("delivers every event unless its options say otherwise", () => {
    const withPolicies = defineEvents(
      { chat: z.string(), score: z.number(), reaction: z.string() },
      { score: { delivery: "latest-wins" }, reaction: { delivery: "drop" } },
    );
    expect(withPolicies.delivery("chat")).toBe("must-deliver");
    expect(withPolicies.delivery("score")).toBe("latest-wins");
    expect(withPolicies.delivery("reaction")).toBe("drop");
    expect(events.delivery("vote")).toBe("must-deliver");
  });

  it("moderates only the events that ask for it", () => {
    const withModeration = defineEvents(
      { question: z.string(), vote: z.string(), score: z.number() },
      { question: { moderated: true }, score: { delivery: "latest-wins" } },
    );
    expect(withModeration.moderated("question")).toBe(true);
    expect(withModeration.delivery("question")).toBe("must-deliver");
    expect(withModeration.moderated("vote")).toBe(false);
    expect(withModeration.moderated("score")).toBe(false);
  });

  it("rejects options for unknown events and unknown policies at compile time", () => {
    const schemas = { score: z.number() };
    // @ts-expect-error "scores" is not an event
    defineEvents(schemas, { scores: { delivery: "drop" } });
    // @ts-expect-error "sometimes" is not a policy
    defineEvents(schemas, { score: { delivery: "sometimes" } });
  });

  it("infers payload types from the schema", () => {
    expectTypeOf<EventData<typeof events.schemas, "vote">>().toEqualTypeOf<{ optionId: string }>();
  });
});
