import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  decodeClientMessage,
  decodeServerMessage,
  defineEvents,
  encode,
  PROTOCOL_VERSION,
} from "../src/index.ts";

const events = defineEvents({
  chat: z.object({ text: z.string().max(280) }),
  reaction: z.object({ emoji: z.enum(["clap", "heart", "fire"]) }),
});

describe("envelope round trip", () => {
  it("encodes and decodes a server event envelope", () => {
    const envelope = {
      v: PROTOCOL_VERSION,
      kind: "event",
      roomId: "stage-1",
      seq: 42,
      ts: 1_790_000_000_000,
      type: "chat",
      data: { text: "hello" },
    } as const;

    const decoded = decodeServerMessage(events, encode(envelope));
    expect(decoded).toEqual({ ok: true, value: envelope });
  });

  it("encodes and decodes a skipped range", () => {
    const skipped = {
      v: PROTOCOL_VERSION,
      kind: "skipped",
      roomId: "stage-1",
      fromSeq: 4,
      toSeq: 9,
    } as const;
    expect(decodeServerMessage(events, encode(skipped))).toEqual({ ok: true, value: skipped });
  });

  it("encodes and decodes every client message kind", () => {
    const messages = [
      { v: PROTOCOL_VERSION, kind: "join", roomId: "stage-1" },
      { v: PROTOCOL_VERSION, kind: "leave", roomId: "stage-1" },
      {
        v: PROTOCOL_VERSION,
        kind: "emit",
        roomId: "stage-1",
        type: "reaction",
        data: { emoji: "clap" },
      },
    ] as const;
    for (const message of messages) {
      expect(decodeClientMessage(events, encode(message))).toEqual({ ok: true, value: message });
    }
  });
});

describe("decode validation", () => {
  it("rejects non-JSON frames", () => {
    expect(decodeClientMessage(events, "{not json")).toMatchObject({
      ok: false,
      error: { code: "invalid_json" },
    });
  });

  it("rejects a bad envelope", () => {
    const frame = JSON.stringify({ v: 1, kind: "jump", roomId: "x" });
    expect(decodeClientMessage(events, frame)).toMatchObject({
      ok: false,
      error: { code: "invalid_envelope" },
    });
  });

  it("rejects room ids with unsafe characters", () => {
    const frame = JSON.stringify({ v: 1, kind: "join", roomId: "../etc" });
    expect(decodeClientMessage(events, frame).ok).toBe(false);
  });

  it("rejects unknown event types", () => {
    const frame = JSON.stringify({ v: 1, kind: "emit", roomId: "r", type: "nope", data: {} });
    expect(decodeClientMessage(events, frame)).toMatchObject({
      ok: false,
      error: { code: "unknown_event" },
    });
  });

  it("rejects payloads that fail the event schema", () => {
    const frame = JSON.stringify({
      v: 1,
      kind: "emit",
      roomId: "r",
      type: "reaction",
      data: { emoji: "thumbs" },
    });
    expect(decodeClientMessage(events, frame)).toMatchObject({
      ok: false,
      error: { code: "invalid_payload" },
    });
  });
});

describe("join with sinceSeq", () => {
  it("round-trips a join that asks for replay", () => {
    const join = { v: PROTOCOL_VERSION, kind: "join", roomId: "stage-1", sinceSeq: 41 } as const;
    expect(decodeClientMessage(events, encode(join))).toEqual({ ok: true, value: join });
  });

  it("rejects a negative or fractional sinceSeq", () => {
    for (const sinceSeq of [-1, 1.5]) {
      const frame = JSON.stringify({ v: PROTOCOL_VERSION, kind: "join", roomId: "x", sinceSeq });
      expect(decodeClientMessage(events, frame)).toMatchObject({
        ok: false,
        error: { code: "invalid_envelope" },
      });
    }
  });

  it("round-trips the room epoch on join and joined", () => {
    const join = {
      v: PROTOCOL_VERSION,
      kind: "join",
      roomId: "stage-1",
      sinceSeq: 41,
      epoch: "e1",
    } as const;
    const joined = {
      v: PROTOCOL_VERSION,
      kind: "joined",
      roomId: "stage-1",
      seq: 42,
      epoch: "e1",
    } as const;
    expect(decodeClientMessage(events, encode(join))).toEqual({ ok: true, value: join });
    expect(decodeServerMessage(events, encode(joined))).toEqual({ ok: true, value: joined });
  });

  it("rejects an empty or oversized epoch", () => {
    for (const epoch of ["", "e".repeat(65)]) {
      const frame = JSON.stringify({ v: PROTOCOL_VERSION, kind: "join", roomId: "x", epoch });
      expect(decodeClientMessage(events, frame)).toMatchObject({
        ok: false,
        error: { code: "invalid_envelope" },
      });
    }
  });

  it("decodes a replay_unavailable error", () => {
    const error = {
      v: PROTOCOL_VERSION,
      kind: "error",
      code: "replay_unavailable",
      message: "sinceSeq is outside the replay window",
      roomId: "stage-1",
    } as const;
    expect(decodeServerMessage(events, encode(error))).toEqual({ ok: true, value: error });
  });
});

describe("moderation frames", () => {
  const pending = {
    v: PROTOCOL_VERSION,
    kind: "pending",
    roomId: "stage-1",
    id: "a1",
    ts: 5,
    type: "reaction",
  } as const;

  it("checks the payload of a pending event against its schema", () => {
    const valid = { ...pending, data: { emoji: "clap" } } as const;
    expect(decodeServerMessage(events, encode(valid))).toEqual({ ok: true, value: valid });
    expect(
      decodeServerMessage(events, encode({ ...pending, data: { emoji: "thumbs" } })),
    ).toMatchObject({ ok: false, error: { code: "invalid_payload", roomId: "stage-1" } });
  });

  it("accepts only approve or reject as a decision", () => {
    const moderate = { v: PROTOCOL_VERSION, kind: "moderate", roomId: "stage-1", id: "a1" };
    const decode = (decision: string) =>
      decodeClientMessage(events, JSON.stringify({ ...moderate, decision }));
    expect(decode("approve").ok).toBe(true);
    expect(decode("reject").ok).toBe(true);
    expect(decode("maybe")).toMatchObject({ ok: false, error: { code: "invalid_envelope" } });
  });
});
