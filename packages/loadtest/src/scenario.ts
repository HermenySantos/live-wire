import { z } from "zod";
import type { Summary } from "./stats.ts";

/** One result per row: the name of a measurement and its value. */
export type Report = Record<string, string | number>;

export interface Scenario<S extends z.ZodObject> {
  readonly about: string;
  /** Every option needs a default. They become flags: `perSecond` is `--per-second`. */
  readonly options: S;
  readonly run: (options: z.output<S>) => Promise<Report>;
}

export function scenario<S extends z.ZodObject>(definition: Scenario<S>): Scenario<S> {
  return definition;
}

/** A positive number that may come from the command line. */
export const amount = z.coerce.number().positive();
/** A whole positive number that may come from the command line. */
export const count = z.coerce.number().int().positive();
/** For example `5,15,25`. */
export const amounts = z.string().transform((text) => text.split(",").map((n) => amount.parse(n)));

export const MIB = 1024 * 1024;

export const ms = ({ p50, p95, p99, max }: Summary) =>
  `p50 ${p50.toFixed(1)}, p95 ${p95.toFixed(1)}, p99 ${p99.toFixed(1)}, max ${max.toFixed(1)}`;
export const percent = (share: number) => `${(share * 100).toFixed(0)}%`;
export const mib = (bytes: number) => (bytes / MIB).toFixed(2);
