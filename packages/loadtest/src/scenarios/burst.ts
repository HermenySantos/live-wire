import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { frameBytes } from "../events.ts";
import { Harness } from "../harness.ts";
import { amounts, count, MIB, type Report, scenario } from "../scenario.ts";

export const burst = scenario({
  about: "Events sent all at once to clients that read as fast as they can. Who looks slow?",
  options: z.object({
    clients: count.default(100),
    sizes: amounts.default([0.5, 1, 2, 4, 6, 8]).describe("size of each burst in MiB"),
    bytes: count.default(1000).describe("added to each event as padding"),
    markKib: count.optional().describe("the server's highWaterMarkBytes, in KiB"),
  }),
  run: async ({ clients, sizes, bytes, markKib }) => {
    const report: Report = {};
    for (const size of sizes) {
      // A new server each time, so one burst cannot leave clients behind for the next.
      const options = markKib === undefined ? {} : { highWaterMarkBytes: markKib * 1024 };
      const disconnected = await Harness.run(options, async (harness) => {
        await harness.join({ group: "all", clients, rooms: 1 });
        const events = Math.ceil((size * MIB) / frameBytes(bytes));
        await harness.server.call("burst", { rooms: 1, count: events, bytes });
        await sleep(1000);
        return (await harness.server.call("metrics", {})).slowDisconnects;
      });
      report[`healthy clients disconnected by ${size} MiB`] = `${disconnected} of ${clients}`;
    }
    return report;
  },
});
