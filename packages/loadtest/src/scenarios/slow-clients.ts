import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { frameBytes } from "../events.ts";
import { Harness } from "../harness.ts";
import { amount, count, MIB, mib, ms, percent, scenario } from "../scenario.ts";
import { summarize } from "../stats.ts";

const WARM_UP_SECONDS = 3;
const BASELINE_SECONDS = 5;

export const slowClients = scenario({
  about: "Some clients of a room stop reading. How far behind do they get, and who else notices?",
  options: z.object({
    healthy: count.default(100),
    stalled: count.default(100),
    perSecond: amount.default(200),
    bytes: count.default(1000).describe("added to each event as padding"),
    seconds: amount.default(30),
    markKib: count.optional().describe("the server's highWaterMarkBytes, in KiB"),
  }),
  run: ({ healthy, stalled, perSecond, bytes, seconds, markKib }) =>
    Harness.run(
      {
        // Stalled clients answer no pings. This test is about the high-water mark, so the
        // heartbeat must not get to them first.
        heartbeatMs: 3_600_000,
        ...(markKib === undefined ? {} : { highWaterMarkBytes: markKib * 1024 }),
      },
      async (harness) => {
        await harness.join({ group: "healthy", clients: healthy, rooms: 1 });
        await harness.join({ group: "stalled", clients: stalled, rooms: 1 });
        const plan = { rooms: 1, perSecond, bytes };
        // The first broadcast only gives Node time to compile the hot code.
        await harness.server.call("broadcast", { ...plan, seconds: WARM_UP_SECONDS });
        await sleep(500);
        await harness.take("healthy");
        await harness.server.call("broadcast", { ...plan, seconds: BASELINE_SECONDS });
        await sleep(500);
        const before = summarize((await harness.take("healthy")).latencies);

        await harness.stall("stalled");
        await harness.clientsBusy(); // start counting here
        const start = await harness.server.call("memory", {});
        const { moments, busy } = await harness.server.call("broadcast", { ...plan, seconds });
        const clientsBusy = await harness.clientsBusy();
        await sleep(500);
        const { latencies, drops } = await harness.take("healthy");
        const during = summarize(latencies);

        // Everything sent since the stall is still on its way to a client that reads nothing.
        const behindAt = (disconnected: number) => {
          const moment = moments.find(({ slowDisconnects }) => slowDisconnects >= disconnected);
          if (!moment) return "never";
          const behind = moment.sent * frameBytes(bytes);
          return `${mib(behind)} MiB behind, after ${(moment.ms / 1000).toFixed(1)} s`;
        };
        const fullest = moments.reduce((a, b) => (b.bufferedBytes > a.bufferedBytes ? b : a));
        const last = moments.at(-1);
        const grown = Math.max(...moments.map(({ rssBytes }) => rssBytes)) - start.rss;

        return {
          "event size, bytes": frameBytes(bytes),
          "sent to each client, MiB/s": ((frameBytes(bytes) * perSecond) / MIB).toFixed(3),
          "stalled clients disconnected": `${last?.slowDisconnects ?? 0} of ${stalled}`,
          "first disconnected": behindAt(1),
          "last disconnected": behindAt(stalled),
          "most waiting for one client, MiB": mib(
            Math.max(...moments.map(({ maxBufferedBytes }) => maxBufferedBytes)),
          ),
          "most waiting for all clients, MiB": mib(fullest.bufferedBytes),
          "server memory grew by, MiB": mib(grown),
          "memory per byte waiting": (grown / fullest.bufferedBytes).toFixed(1),
          "healthy clients disconnected": drops,
          "healthy latency before, ms": ms(before),
          "healthy latency during, ms": ms(during),
          "server busy": percent(busy),
          "busiest client process": percent(clientsBusy),
        };
      },
    ),
});
