import type { z } from "zod";

/** A map from event name to the Zod schema of its payload. */
export type EventMap = Record<string, z.ZodType>;

/** The string keys of an event map. */
export type EventName<E extends EventMap> = keyof E & string;

/** The parsed payload type for one event. */
export type EventData<E extends EventMap, K extends EventName<E>> = z.output<E[K]>;

/** The payload type a caller is allowed to send for one event (before defaults and transforms). */
export type EventInput<E extends EventMap, K extends EventName<E>> = z.input<E[K]>;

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
}

/**
 * Define the events an application can send over the wire.
 *
 * @example
 * const events = defineEvents({
 *   vote: z.object({ optionId: z.string() }),
 * });
 */
export function defineEvents<const E extends EventMap>(schemas: E): EventRegistry<E> {
  const names = Object.freeze(Object.keys(schemas)) as readonly EventName<E>[];
  if (names.length === 0) {
    throw new Error("defineEvents: at least one event is required");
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
      const result = schema.safeParse(data);
      if (!result.success) {
        return { ok: false, message: result.error.message };
      }
      return { ok: true, data: result.data as EventData<E, K> };
    },
  });
}
