import { eventTypeSchema } from "@live-wire/core";
import type { AcceptedEvent } from "@live-wire/server";
import type { MsgHdrs } from "@nats-io/transport-node";
import { z } from "zod";

// What the streams hold, checked on the way back in. The payload itself is not matched to its
// event's schema again: another live-wire server has done that, and doing it twice would apply a
// transform twice.

const eventSchema = z
  .object({
    type: eventTypeSchema,
    // JSON leaves out a payload that is undefined.
    data: z.unknown().optional(),
    ts: z.number().int().nonnegative(),
  })
  .transform(({ type, data, ts }): AcceptedEvent => ({ type, data, ts }));

export function encodeEvent({ type, data, ts }: AcceptedEvent): string {
  return JSON.stringify({ type, data, ts });
}

/** The header that says what a message in a queue stream means. */
export const STATUS = "Live-Wire-Status";
/** On an approved event it is the queue id. NATS stores a second one with the same id only once. */
export const MESSAGE_ID = "Nats-Msg-Id";

/** One message of a room's event stream. `rev` is its place there, which is also the `seq`. */
export interface EventChange {
  readonly log: "events";
  readonly rev: number;
  readonly event: AcceptedEvent;
  /** The queue id of an event that a moderator approved. */
  readonly item: string | undefined;
}

/** One message of a room's queue stream. `rev` is its place there. */
export interface QueueChange {
  readonly log: "queue";
  readonly rev: number;
  readonly id: string;
  /** Approved means that the event will be published. Closed is published or rejected. */
  readonly status: "pending" | "approved" | "closed";
  /** Undefined once closed. */
  readonly event: AcceptedEvent | undefined;
}

export type Change = EventChange | QueueChange;

/** A stored message and a published one look different in the NATS client. These parts are alike. */
export interface Received {
  readonly subject: string;
  readonly headers: MsgHdrs | undefined;
  readonly rev: number;
  json(): unknown;
}

const revSchema = z.number().int().positive();
const statusSchema = z.enum(["pending", "approved", "closed"]);

export function parseEvent({ headers, rev, json }: Received): EventChange {
  const item = headers?.get(MESSAGE_ID) || undefined;
  return { log: "events", rev: revSchema.parse(rev), event: eventSchema.parse(json()), item };
}

export function parseQueued({ subject, headers, rev, json }: Received): QueueChange {
  const status = statusSchema.parse(headers?.get(STATUS));
  const event = status === "closed" ? undefined : eventSchema.parse(json());
  const id = subject.slice(subject.lastIndexOf(".") + 1);
  return { log: "queue", rev: revSchema.parse(rev), id, status, event };
}

/** An entry in the stream of removals. `from` is the server that wrote it. */
export const removalSchema = z.object({ from: z.string(), roomId: z.string(), person: z.string() });
