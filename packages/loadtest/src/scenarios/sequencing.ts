import { z } from "zod";
import { brokerKindSchema } from "../broker.ts";
import { Harness, sum } from "../harness.ts";
import { amount, count, ms, percent, scenario } from "../scenario.ts";
import { summarize } from "../stats.ts";

export const sequencing = scenario({
  about:
    "Servers broadcast through Redis or NATS as fast as it hands out seqs, to rooms without members.",
  options: z.object({
    servers: count.default(3).describe("processes that broadcast, all to the same rooms"),
    adapter: brokerKindSchema.default("redis"),
    rooms: count.default(1),
    inFlight: count.default(50).describe("broadcasts of each server that wait at any time"),
    bytes: count.default(200).describe("added to each event as padding"),
    seconds: amount.default(5),
  }),
  run: ({ servers, adapter, rooms, inFlight, bytes, seconds }) =>
    Harness.run(
      { servers, broker: adapter },
      async (harness) => {
        // The rooms outlive their members by the grace period. Without any, no time goes into
        // sending, and what is left is the cost of putting events in order.
        const failed = await harness.join({ group: "openers", clients: rooms, rooms });
        if (failed > 0) throw new Error("could not open the rooms");
        await harness.cut("openers", 3_600_000);

        const flood = (time: number) =>
          Promise.all(
            harness.servers.map((server) =>
              server.call("flood", { rooms, inFlight, bytes, seconds: time }),
            ),
          );
        await flood(1); // warm up
        const before = (await harness.broker?.cpuMs()) ?? 0;
        const parts = await flood(seconds);
        const brokerCpuMs = ((await harness.broker?.cpuMs()) ?? 0) - before;
        const waits = summarize(parts.map(({ waits }) => waits));
        return {
          "events per second": Math.round(waits.count / seconds),
          "waiting for a seq, ms": ms(waits),
          "broker, of one core": percent(brokerCpuMs / (seconds * 1000)),
          "broker CPU per event, us": ((brokerCpuMs * 1000) / waits.count).toFixed(1),
          "busiest server": percent(Math.max(...parts.map(({ busy }) => busy))),
          "server CPU per event, us": (
            (sum(parts.map(({ cpuMs }) => cpuMs)) * 1000) /
            waits.count
          ).toFixed(1),
        };
      },
      1,
    ),
});
