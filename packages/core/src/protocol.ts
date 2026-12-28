import { z } from "zod";
import type { EventData, EventMap, EventName } from "./events.ts";

/** Wire protocol version. Bump on any breaking change to the envelope. */
export const PROTOCOL_VERSION = 1;

/**
 * WebSocket close code for a client that could not keep up with `must-deliver` events. The
 * client should reconnect and replay. 4000 to 4999 is the range left to applications.
 */
export const CLOSE_SLOW_CONSUMER = 4008;

/**
 * The standard WebSocket close code for a frame over the receiver's size limit. `ws` sends it
 * by itself. No error frame comes first, because the connection cannot be used after it.
 */
export const CLOSE_FRAME_TOO_LARGE = 1009;

/**
 * The registered WebSocket close code for "try again later". The server cannot take a join right
 * now, because the state it shares with other servers is out of reach. The client reconnects.
 */
export const CLOSE_TRY_AGAIN_LATER = 1013;

/**
 * WebSocket close code for a client with no protocol version in common with the server. The
 * client should not reconnect: it needs an update, which in a browser means a page reload.
 */
export const CLOSE_UNSUPPORTED_VERSION = 4010;

export const roomIdSchema = z
  .string()
  .min(1)
  .max(128)
  .regex(/^[\w.:-]+$/, "roomId may only contain letters, digits, _ . : -");

const version = z.literal(PROTOCOL_VERSION);
export const eventTypeSchema = z.string().min(1).max(64);
const seq = z.number().int().nonnegative();
/**
 * Names one run of a room's `seq` counter. A room that is created again, after a server
 * restart or its grace period, counts from 1 under a new epoch. Opaque: only compare it.
 */
const epoch = z.string().min(1).max(64);
/**
 * Names one event in a room's moderation queue. Random, so an answer meant for an event from
 * before a server restart can never reach another one. Opaque: only send it back.
 */
const pendingId = z.string().min(1).max(64);
/**
 * Names one emit, so that its sender knows what an answer is about. The client picks it and the
 * server only sends it back, to that client alone.
 */
const emitId = z.string().min(1).max(64);

/** Messages a client sends to the server. */
export const clientMessageSchema = z.discriminatedUnion("kind", [
  /** `epoch` is the one `sinceSeq` was seen under. It has no meaning without `sinceSeq`. */
  z.object({
    v: version,
    kind: z.literal("join"),
    roomId: roomIdSchema,
    sinceSeq: seq.optional(),
    epoch: epoch.optional(),
  }),
  z.object({ v: version, kind: z.literal("leave"), roomId: roomIdSchema }),
  z.object({
    v: version,
    kind: z.literal("emit"),
    roomId: roomIdSchema,
    type: eventTypeSchema,
    data: z.unknown(),
    emitId: emitId.optional(),
  }),
  /** A moderator's answer to one `pending` event. */
  z.object({
    v: version,
    kind: z.literal("moderate"),
    roomId: roomIdSchema,
    id: pendingId,
    decision: z.enum(["approve", "reject"]),
  }),
  /**
   * "Are you still there?" The server answers `pong`. Browsers do not let a page send or see
   * the pings that WebSocket has of its own, so a client needs these to find a dead connection.
   */
  z.object({ v: version, kind: z.literal("ping") }),
]);

export const errorCodeSchema = z.enum([
  "invalid_json",
  "invalid_envelope",
  "unknown_event",
  "invalid_payload",
  "not_in_room",
  "too_many_rooms",
  "join_forbidden",
  "emit_forbidden",
  "rate_limited",
  "queue_full",
  "moderate_forbidden",
  "not_pending",
  "replay_unavailable",
  "unsupported_version",
  "unavailable",
]);

/** What became of an event that waited for a moderator. */
export const moderationDecisionSchema = z.enum(["approved", "rejected"]);

/** Messages the server sends to a client. */
export const serverMessageSchema = z.discriminatedUnion("kind", [
  z.object({
    v: version,
    kind: z.literal("event"),
    roomId: roomIdSchema,
    seq,
    ts: z.number().int().nonnegative(),
    type: eventTypeSchema,
    data: z.unknown(),
  }),
  /**
   * Sent after a join. `seq` is the last sequence number issued in the room. The server
   * always sends `epoch`; it is optional so that adding it did not break protocol version 1.
   * `moderator` is only there, and true, when the server made this client a moderator. The
   * room's whole queue then follows as `pending` frames. It also comes unasked, followed by
   * `replay_unavailable`, when the server lost the room's history while the client was in it.
   */
  z.object({
    v: version,
    kind: z.literal("joined"),
    roomId: roomIdSchema,
    seq,
    epoch: epoch.optional(),
    moderator: z.boolean().optional(),
  }),
  z.object({ v: version, kind: z.literal("left"), roomId: roomIdSchema }),
  /**
   * The server chose not to send this connection the events `fromSeq` to `toSeq` (both
   * included), following their delivery policy. The hole in `seq` is not a loss.
   */
  z.object({
    v: version,
    kind: z.literal("skipped"),
    roomId: roomIdSchema,
    fromSeq: seq,
    toSeq: seq,
  }),
  /** To moderators only: an event that waits for approval. `ts` is when it was submitted. */
  z.object({
    v: version,
    kind: z.literal("pending"),
    roomId: roomIdSchema,
    id: pendingId,
    ts: z.number().int().nonnegative(),
    type: eventTypeSchema,
    data: z.unknown(),
  }),
  /** To moderators only: a `pending` event was approved or rejected, by any of them. */
  z.object({ v: version, kind: z.literal("resolved"), roomId: roomIdSchema, id: pendingId }),
  /**
   * To the sender only: a moderator decided on its event. Only sent for an emit that had an
   * `emitId`, so a client from before this frame existed never gets one.
   */
  z.object({
    v: version,
    kind: z.literal("decided"),
    roomId: roomIdSchema,
    emitId,
    decision: moderationDecisionSchema,
  }),
  /** The answer to `ping`. */
  z.object({ v: version, kind: z.literal("pong") }),
  z.object({
    v: version,
    kind: z.literal("error"),
    code: errorCodeSchema,
    message: z.string(),
    roomId: roomIdSchema.optional(),
    /** The refused emit, if it had one. */
    emitId: emitId.optional(),
  }),
]);

export type ModerationDecision = z.infer<typeof moderationDecisionSchema>;
export type ErrorCode = z.infer<typeof errorCodeSchema>;
export type RawClientMessage = z.infer<typeof clientMessageSchema>;
export type RawServerMessage = z.infer<typeof serverMessageSchema>;

/** A typed event envelope: the payload is narrowed by `type`. */
export type EventEnvelope<E extends EventMap, K extends EventName<E> = EventName<E>> = {
  [P in K]: {
    readonly v: typeof PROTOCOL_VERSION;
    readonly kind: "event";
    readonly roomId: string;
    /** Per-room, strictly increasing, starts at 1 in each epoch of the room. */
    readonly seq: number;
    /** Server time in epoch milliseconds when the event was sequenced. */
    readonly ts: number;
    readonly type: P;
    readonly data: EventData<E, P>;
  };
}[K];

export type EmitMessage<E extends EventMap, K extends EventName<E> = EventName<E>> = {
  [P in K]: {
    readonly v: typeof PROTOCOL_VERSION;
    readonly kind: "emit";
    readonly roomId: string;
    readonly type: P;
    readonly data: EventData<E, P>;
    readonly emitId?: string | undefined;
  };
}[K];

/** An event in the moderation queue, as moderators see it: the payload is narrowed by `type`. */
export type PendingEnvelope<E extends EventMap, K extends EventName<E> = EventName<E>> = {
  [P in K]: {
    readonly v: typeof PROTOCOL_VERSION;
    readonly kind: "pending";
    readonly roomId: string;
    readonly id: string;
    /** Server time in epoch milliseconds when the event entered the queue. */
    readonly ts: number;
    readonly type: P;
    readonly data: EventData<E, P>;
  };
}[K];

export type ClientMessage<E extends EventMap> =
  | Extract<RawClientMessage, { kind: "join" | "leave" | "moderate" | "ping" }>
  | EmitMessage<E>;

export type ServerMessage<E extends EventMap> =
  | Extract<
      RawServerMessage,
      { kind: "joined" | "left" | "skipped" | "resolved" | "decided" | "pong" | "error" }
    >
  | EventEnvelope<E>
  | PendingEnvelope<E>;
