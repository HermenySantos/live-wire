import { z } from "zod";
import type { EventMap, EventRegistry } from "./events.ts";
import { describeIssues } from "./issues.ts";
import {
  type ClientMessage,
  clientMessageSchema,
  type ErrorCode,
  type RawClientMessage,
  type RawServerMessage,
  type ServerMessage,
  serverMessageSchema,
} from "./protocol.ts";
import { SUPPORTED_VERSIONS } from "./version.ts";

/** All that is read of a frame before its version is known to be one this build speaks. */
const versionedSchema = z.object({ v: z.number() });

export interface DecodeError {
  readonly code: Extract<
    ErrorCode,
    | "invalid_json"
    | "unsupported_version"
    | "invalid_envelope"
    | "unknown_event"
    | "invalid_payload"
  >;
  readonly message: string;
  /** Set when the envelope was valid and only the event in it was refused. */
  readonly roomId?: string;
  /** The refused event's place in the room, on frames from the server. */
  readonly seq?: number;
  /** The refused emit's id, on frames from a client that sends one. */
  readonly emitId?: string;
}

export type DecodeResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: DecodeError };

/** Serialize a protocol message. Text frames carrying JSON for now (see ADR 0001). */
export function encode(message: RawClientMessage | RawServerMessage): string {
  return JSON.stringify(message);
}

function parseJson(raw: string): DecodeResult<unknown> {
  try {
    return { ok: true, value: JSON.parse(raw) as unknown };
  } catch {
    return { ok: false, error: { code: "invalid_json", message: "Frame is not valid JSON" } };
  }
}

function decodeWith<S extends z.ZodType, E extends EventMap, T>(
  schema: S,
  registry: EventRegistry<E>,
  raw: string,
): DecodeResult<T> {
  const json = parseJson(raw);
  if (!json.ok) return json;

  const versioned = versionedSchema.safeParse(json.value);
  if (versioned.success && !SUPPORTED_VERSIONS.includes(versioned.data.v)) {
    const supported = SUPPORTED_VERSIONS.join(", ");
    return {
      ok: false,
      error: {
        code: "unsupported_version",
        message: `Protocol version ${versioned.data.v} is not supported (supported: ${supported})`,
      },
    };
  }

  const envelope = schema.safeParse(json.value);
  if (!envelope.success) {
    return {
      ok: false,
      error: { code: "invalid_envelope", message: describeIssues(envelope.error) },
    };
  }

  const message = envelope.data as {
    kind: string;
    type?: string;
    data?: unknown;
    roomId?: string;
    seq?: number;
    emitId?: string;
  };
  if (message.kind === "emit" || message.kind === "event" || message.kind === "pending") {
    const { type = "", roomId, seq, emitId } = message;
    const refuse = (code: DecodeError["code"], reason: string): DecodeResult<T> => ({
      ok: false,
      error: {
        code,
        message: reason,
        ...(roomId === undefined ? {} : { roomId }),
        ...(seq === undefined ? {} : { seq }),
        ...(emitId === undefined ? {} : { emitId }),
      },
    });
    if (!registry.has(type)) return refuse("unknown_event", `Unknown event "${type}"`);
    const payload = registry.parse(type, message.data);
    if (!payload.ok) return refuse("invalid_payload", payload.message);
    return { ok: true, value: { ...message, data: payload.data } as T };
  }

  return { ok: true, value: message as T };
}

/** Decode and validate a frame received by the server. */
export function decodeClientMessage<E extends EventMap>(
  registry: EventRegistry<E>,
  raw: string,
): DecodeResult<ClientMessage<E>> {
  return decodeWith(clientMessageSchema, registry, raw);
}

/** Decode and validate a frame received by the client. */
export function decodeServerMessage<E extends EventMap>(
  registry: EventRegistry<E>,
  raw: string,
): DecodeResult<ServerMessage<E>> {
  return decodeWith(serverMessageSchema, registry, raw);
}
