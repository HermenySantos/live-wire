import { defineEvents } from "@live-wire/core";
import { z } from "zod";

export const pollOptions = ["tabs", "spaces"] as const;

/** Shared by the server, the Node demo and any browser page. */
export const pollEvents = defineEvents(
  {
    vote: z.object({ option: z.enum(pollOptions) }),
    results: z.object({
      counts: z.record(z.enum(pollOptions), z.number().int().nonnegative()),
      total: z.number().int().nonnegative(),
    }),
  },
  // Each result replaces the one before, so a slow phone only needs the newest.
  { results: { delivery: "latest-wins" } },
);

export type PollEvents = typeof pollEvents.schemas;
