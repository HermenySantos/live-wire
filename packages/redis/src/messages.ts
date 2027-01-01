import { eventTypeSchema, moderationDecisionSchema } from "@live-wire/core";
import type { AcceptedEvent } from "@live-wire/server";
import { z } from "zod";

// What the scripts store and publish, checked on the way back in. The payload itself is not
// matched to its event's schema again: another live-wire server has done that, and doing it twice
// would apply a transform twice.

const eventSchema = z.object({
  type: eventTypeSchema,
  // JSON leaves out a payload that is undefined.
  data: z.unknown().optional(),
  ts: z.number().int().nonnegative(),
});

export function encodeEvent({ type, data, ts }: AcceptedEvent): string {
  return JSON.stringify({ type, data, ts });
}

const storedEventSchema = z
  .string()
  .transform((text, context) => {
    try {
      return JSON.parse(text) as unknown;
    } catch {
      context.addIssue({ code: "custom", message: "not valid JSON" });
      return z.NEVER;
    }
  })
  .pipe(eventSchema)
  .transform(({ type, data, ts }): AcceptedEvent => ({ type, data, ts }));

const number = z.coerce.number().int().nonnegative();

const fields = { epoch: z.string(), rev: number };

const changeSchema = z.discriminatedUnion("kind", [
  z.object({ ...fields, kind: z.literal("event"), name: number, event: storedEventSchema }),
  z.object({ ...fields, kind: z.literal("pending"), name: z.string(), event: storedEventSchema }),
  z.object({
    ...fields,
    kind: z.literal("resolved"),
    name: z.string(),
    // Servers with live-wire 0.1 leave it out.
    decision: moderationDecisionSchema.optional(),
  }),
]);

/** One change to a room, as published. `name` is the seq of an event, and else a queue id. */
export type Change = z.infer<typeof changeSchema>;

export function parseChange(message: string): Change {
  const [, epoch, rev, kind, name, body] = /^(\S+) (\d+) (\S+) (\S+) (.*)$/s.exec(message) ?? [];
  const decision = body || undefined;
  return changeSchema.parse({ epoch, rev, kind, name, event: body, decision });
}

export interface QueuedEvent {
  readonly id: string;
  readonly rev: number;
  readonly event: AcceptedEvent;
}

/** `id, "<rev> <event>", id, ...` as `HGETALL` returns it in a script, in no order. */
const queueSchema = z.array(z.string()).transform((flat): QueuedEvent[] => {
  const queue: QueuedEvent[] = [];
  for (let i = 0; i < flat.length; i += 2) {
    const [id = "", entry = ""] = [flat[i], flat[i + 1]];
    const space = entry.indexOf(" ");
    const event = storedEventSchema.parse(entry.slice(space + 1));
    queue.push({ id, rev: number.parse(entry.slice(0, space)), event });
  }
  return queue.sort((a, b) => a.rev - b.rev);
});

export const snapshotSchema = z
  .tuple([z.string(), number, number, z.array(storedEventSchema), queueSchema])
  .transform(([epoch, rev, seq, events, queue]) => ({ epoch, rev, seq, events, queue }));

/** An entry in the log of removals. `from` is the server that wrote it. */
export const removalSchema = z.object({ from: z.string(), roomId: z.string(), person: z.string() });

/** What the `sync` script returns. */
export type Snapshot = z.infer<typeof snapshotSchema>;
