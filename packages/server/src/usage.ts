import { z } from "zod";

/** What one person has emitted: how many events, and how many of each type that has its own limit. */
export interface Usage {
  total: number;
  readonly byType: Map<string, number>;
}

/** Brokers refuse large messages, NATS above 1 MiB. In UTF-8 a character takes up to 3 bytes. */
const MAX_CHARACTERS = 128 * 1024;

const countSchema = z.number().int().nonnegative();
const usageSchema = z.array(
  z.tuple([z.string(), countSchema, z.array(z.tuple([z.string(), countSchema]))]),
);

/** For the other servers, in as many messages as it takes. */
export function encodeUsage(people: ReadonlyMap<string, Usage>): string[] {
  const messages: string[] = [];
  let entries: string[] = [];
  let size = 0;
  const finish = () => {
    if (entries.length > 0) messages.push(`[${entries.join()}]`);
    entries = [];
    size = 0;
  };
  for (const [person, { total, byType }] of people) {
    const entry = JSON.stringify([person, total, [...byType]]);
    if (size + entry.length > MAX_CHARACTERS) finish();
    entries.push(entry);
    size += entry.length + 1;
  }
  finish();
  return messages;
}

/** Throws if another server sent something else. */
export function parseUsage(message: string): Map<string, Usage> {
  const entries = usageSchema.parse(JSON.parse(message));
  return new Map(
    entries.map(([person, total, byType]) => [person, { total, byType: new Map(byType) }]),
  );
}
