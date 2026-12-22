import type { z } from "zod";
import { describeIssues } from "./issues.ts";
import { eventTypeSchema } from "./protocol.ts";

/**
 * How many arrays and objects a payload may nest inside each other. `JSON.parse` accepts any
 * depth, but `JSON.stringify` and recursive schemas overflow the stack on a deep one, so a
 * small frame of brackets could crash the server.
 */
export const MAX_PAYLOAD_DEPTH = 64;

function isDeeperThan(value: unknown, limit: number): boolean {
  if (typeof value !== "object" || value === null) return false;
  return limit === 0 || Object.values(value).some((child) => isDeeperThan(child, limit - 1));
}

/** A map from event name to the Zod schema of its payload. */
export type EventMap = Record<string, z.ZodType>;

/** The string keys of an event map. */
export type EventName<E extends EventMap> = keyof E & string;

/** The parsed payload type for one event. */
export type EventData<E extends EventMap, K extends EventName<E>> = z.output<E[K]>;

/** The payload type a caller is allowed to send for one event (before defaults and transforms). */
export type EventInput<E extends EventMap, K extends EventName<E>> = z.input<E[K]>;

/**
 * What the server does with an event when a connection is too slow to take it.
 *
 * - `must-deliver`: disconnect the slow client. It reconnects and replays what it missed.
 * - `latest-wins`: hold only the newest event of this type and send it once the client
 *   catches up. For state that replaces itself, such as scores and poll results.
 * - `drop`: skip the event for that client. For ephemeral events, such as reactions.
 */
export type DeliveryPolicy = "must-deliver" | "latest-wins" | "drop";

/** Settings for one event type, next to its schema. */
export interface EventOptions {
  /** Defaults to `must-deliver`. */
  readonly delivery?: DeliveryPolicy;
  /**
   * Hold what clients emit until a moderator approves it. It has no `seq` and reaches nobody
   * but moderators before that. Defaults to false.
   */
  readonly moderated?: boolean;
}

export type PayloadResult<T> =
  | { readonly ok: true; readonly data: T }
  | { readonly ok: false; readonly message: string };

/**
 * The single source of truth for a live-wire application. Both the server and the
 * client are created from the same registry, so every event name and payload is
 * checked at compile time and validated at runtime.
 */
export interface EventRegistry<E extends EventMap> {
  readonly schemas: E;
  readonly names: readonly EventName<E>[];
  has(type: string): type is EventName<E>;
  parse<K extends EventName<E>>(type: K, data: unknown): PayloadResult<EventData<E, K>>;
  /** How the server treats this event for a slow connection. */
  delivery(type: EventName<E>): DeliveryPolicy;
  /** Whether a client's emit of this event waits for a moderator. */
  moderated(type: EventName<E>): boolean;
}

/**
 * Define the events an application can send over the wire. The optional second argument
 * sets options per event.
 *
 * @example
 * const events = defineEvents({
 *   vote: z.object({ optionId: z.string() }),
 *   results: z.object({ total: z.number() }),
 * }, {
 *   results: { delivery: "latest-wins" },
 * });
 */
export function defineEvents<const E extends EventMap>(
  schemas: E,
  options: { readonly [K in EventName<NoInfer<E>>]?: EventOptions } = {},
): EventRegistry<E> {
  const names = Object.freeze(Object.keys(schemas)) as readonly EventName<E>[];
  if (names.length === 0) {
    throw new Error("defineEvents: at least one event is required");
  }

  for (const name of names) {
    const valid = eventTypeSchema.safeParse(name);
    // Every frame with this name would be refused, so fail at startup instead.
    if (!valid.success) {
      throw new Error(`defineEvents: bad event name "${name}": ${describeIssues(valid.error)}`);
    }
  }

  return Object.freeze({
    schemas,
    names,
    has(type: string): type is EventName<E> {
      return Object.hasOwn(schemas, type);
    },
    parse<K extends EventName<E>>(type: K, data: unknown): PayloadResult<EventData<E, K>> {
      const schema = schemas[type];
      if (!schema) {
        return { ok: false, message: `Unknown event "${type}"` };
      }
      if (isDeeperThan(data, MAX_PAYLOAD_DEPTH)) {
        return { ok: false, message: `Payload nests deeper than ${MAX_PAYLOAD_DEPTH} levels` };
      }
      const result = schema.safeParse(data);
      if (!result.success) {
        return { ok: false, message: describeIssues(result.error) };
      }
      return { ok: true, data: result.data as EventData<E, K> };
    },
    delivery(type: EventName<E>): DeliveryPolicy {
      return options[type]?.delivery ?? "must-deliver";
    },
    moderated(type: EventName<E>): boolean {
      return options[type]?.moderated ?? false;
    },
  });
}
