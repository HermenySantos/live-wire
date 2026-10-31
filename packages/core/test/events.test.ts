import { describe, expect, expectTypeOf, it } from "vitest";
import { z } from "zod";
import { defineEvents, type EventData } from "../src/index.ts";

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

  it("rejects an empty event map", () => {
    expect(() => defineEvents({})).toThrow(/at least one event/);
  });

  it("infers payload types from the schema", () => {
    expectTypeOf<EventData<typeof events.schemas, "vote">>().toEqualTypeOf<{ optionId: string }>();
  });
});
