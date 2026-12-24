import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  decodeClientMessage,
  decodeServerMessage,
  defineEvents,
  encode,
  errorCodeSchema,
  MAX_PAYLOAD_DEPTH,
  type RawClientMessage,
  type RawServerMessage,
} from "../src/index.ts";

/** `any` takes every JSON value, `chat` only some, so both outcomes are reached. */
const events = defineEvents({
  any: z.unknown(),
  chat: z.object({ text: z.string().max(280) }),
});

// Written out here on purpose, rather than built from the schemas under test.
const ROOM_ID_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.:-";
const roomId = fc.string({
  unit: fc.constantFrom(...ROOM_ID_CHARS),
  minLength: 1,
  maxLength: 128,
});
const seq = fc.nat({ max: Number.MAX_SAFE_INTEGER });
const epoch = fc.string({ minLength: 1, maxLength: 64 });
const pendingId = fc.string({ minLength: 1, maxLength: 64 });
const emitId = fc.string({ minLength: 1, maxLength: 64 });
const v = fc.constant(1 as const);
/** JSON has no -0: it is written as 0, so the round trip starts from what JSON can hold. */
const jsonValue = fc.jsonValue().map((value): unknown => JSON.parse(JSON.stringify(value)));
const payload = fc.oneof(
  fc.record({ type: fc.constant("any"), data: jsonValue }),
  fc.record({
    type: fc.constant("chat"),
    data: fc.record({ text: fc.string({ unit: "grapheme", maxLength: 40 }) }),
  }),
);

const clientMessage: fc.Arbitrary<RawClientMessage> = fc.oneof(
  fc.record(
    { v, kind: fc.constant("join" as const), roomId, sinceSeq: seq, epoch },
    { requiredKeys: ["v", "kind", "roomId"] },
  ),
  fc.record({ v, kind: fc.constant("leave" as const), roomId }),
  fc.tuple(roomId, payload, fc.option(emitId, { nil: undefined })).map(([room, event, id]) => ({
    v: 1 as const,
    kind: "emit" as const,
    roomId: room,
    ...event,
    ...(id === undefined ? {} : { emitId: id }),
  })),
  fc.record({
    v,
    kind: fc.constant("moderate" as const),
    roomId,
    id: pendingId,
    decision: fc.constantFrom("approve" as const, "reject" as const),
  }),
  fc.record({ v, kind: fc.constant("ping" as const) }),
);

const serverMessage: fc.Arbitrary<RawServerMessage> = fc.oneof(
  fc.tuple(roomId, seq, seq, payload).map(([id, n, ts, event]) => ({
    v: 1 as const,
    kind: "event" as const,
    roomId: id,
    seq: n,
    ts,
    ...event,
  })),
  fc.record(
    { v, kind: fc.constant("joined" as const), roomId, seq, epoch, moderator: fc.boolean() },
    { requiredKeys: ["v", "kind", "roomId", "seq"] },
  ),
  fc.record({ v, kind: fc.constant("left" as const), roomId }),
  fc.record({ v, kind: fc.constant("skipped" as const), roomId, fromSeq: seq, toSeq: seq }),
  fc.tuple(roomId, pendingId, seq, payload).map(([room, id, ts, event]) => ({
    v: 1 as const,
    kind: "pending" as const,
    roomId: room,
    id,
    ts,
    ...event,
  })),
  fc.record({ v, kind: fc.constant("resolved" as const), roomId, id: pendingId }),
  fc.record({
    v,
    kind: fc.constant("decided" as const),
    roomId,
    emitId,
    decision: fc.constantFrom("approved" as const, "rejected" as const),
  }),
  fc.record({ v, kind: fc.constant("pong" as const) }),
  fc.record(
    {
      v,
      kind: fc.constant("error" as const),
      code: fc.constantFrom(...errorCodeSchema.options),
      message: fc.string(),
      roomId,
      emitId,
    },
    { requiredKeys: ["v", "kind", "code", "message"] },
  ),
);

/** A valid frame with some fields replaced or added, so it fails deep inside the decoder. */
const damagedFrame = fc
  .tuple(
    fc.oneof(clientMessage, serverMessage),
    fc.dictionary(
      fc.constantFrom(
        ...["v", "kind", "roomId", "seq", "sinceSeq", "epoch", "type", "data", "extra"],
        ...["id", "decision", "moderator", "emitId"],
      ),
      fc.jsonValue(),
      { minKeys: 1, maxKeys: 3 },
    ),
  )
  .map(([message, changes]) => JSON.stringify({ ...message, ...changes }));

const anyFrame = fc.oneof(
  fc.string(),
  fc.jsonValue().map((value) => JSON.stringify(value)),
  damagedFrame,
  fc.oneof(clientMessage, serverMessage).map(encode),
);

const directions = [
  { side: "server", decode: (raw: string) => decodeClientMessage(events, raw) },
  { side: "client", decode: (raw: string) => decodeServerMessage(events, raw) },
];

describe("codec properties", () => {
  it("decodes every client message to exactly what was encoded", () => {
    fc.assert(
      fc.property(clientMessage, (message) => {
        expect(decodeClientMessage(events, encode(message))).toEqual({ ok: true, value: message });
      }),
    );
  });

  it("decodes every server message to exactly what was encoded", () => {
    fc.assert(
      fc.property(serverMessage, (message) => {
        expect(decodeServerMessage(events, encode(message))).toEqual({ ok: true, value: message });
      }),
    );
  });

  it.each(directions)("never throws on the $side, whatever arrives", ({ decode }) => {
    fc.assert(
      fc.property(anyFrame, (raw) => {
        const result = decode(raw);
        if (result.ok) {
          // Whatever is accepted is safe to pass on: it survives another trip unchanged.
          expect(decode(encode(result.value))).toEqual(result);
        } else {
          expect(errorCodeSchema.options).toContain(result.error.code);
          expect(result.error.message.length).toBeLessThan(350);
        }
      }),
      { numRuns: 1000 },
    );
  });

  it("accepts a room id only if it follows the documented rules", () => {
    const candidate = fc.oneof(
      roomId,
      fc.string({ unit: "binary", maxLength: 130 }),
      fc.string({ unit: fc.constantFrom("a", "Z", "0", ":", "\n", "é", " "), maxLength: 4 }),
      fc.string({ unit: fc.constant("a"), minLength: 126, maxLength: 131 }),
    );
    fc.assert(
      fc.property(candidate, (id) => {
        const follows =
          id.length >= 1 &&
          id.length <= 128 &&
          [...id].every((char) => ROOM_ID_CHARS.includes(char));
        const frame = JSON.stringify({ v: 1, kind: "leave", roomId: id });
        expect(decodeClientMessage(events, frame).ok).toBe(follows);
      }),
      { numRuns: 500 },
    );
  });

  it("accepts a payload only up to the nesting limit", () => {
    fc.assert(
      fc.property(fc.integer({ min: 0, max: 20_000 }), fc.boolean(), (depth, inArrays) => {
        const [open, close] = inArrays ? ["[", "]"] : ['{"a":', "}"];
        const data = `${open.repeat(depth)}1${close.repeat(depth)}`;
        const frame = `{"v":1,"kind":"emit","roomId":"r","type":"any","data":${data}}`;
        expect(decodeClientMessage(events, frame).ok).toBe(depth <= MAX_PAYLOAD_DEPTH);
      }),
      {
        examples: [
          [64, true],
          [65, true],
          [64, false],
          [65, false],
        ],
      },
    );
  });
});
