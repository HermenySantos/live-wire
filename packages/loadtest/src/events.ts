import { defineEvents, encode, PROTOCOL_VERSION } from "@live-wire/core";
import { z } from "zod";

/** `sentAt` is on the clock of `nowMs`. `pad` brings the event to the size under test. */
export const events = defineEvents({ tick: z.object({ sentAt: z.number(), pad: z.string() }) });

export const roomName = (index: number) => `load:${index}`;

/**
 * Milliseconds on the system's monotonic clock. Every process on one machine reads the same
 * one, so a time taken in the server can be compared in a client. `performance.now()` starts
 * at zero in each process, and `Date.now()` has no digits below a millisecond.
 */
export const nowMs = () => Number(process.hrtime.bigint()) / 1e6;

/** Size on the wire of one event with `bytes` of padding, envelope included. */
export function frameBytes(bytes: number): number {
  const data = { sentAt: nowMs(), pad: "x".repeat(bytes) };
  const [roomId, seq, ts] = [roomName(100), 1000, Date.now()];
  const event = {
    v: PROTOCOL_VERSION,
    kind: "event",
    roomId,
    seq,
    ts,
    type: "tick",
    data,
  } as const;
  return Buffer.byteLength(encode(event));
}
