import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { Harness } from "../harness.ts";
import { amount, count, ms, percent, scenario } from "../scenario.ts";
import { summarize } from "../stats.ts";

const WARM_UP_SECONDS = 3;

export const goLive = scenario({
  about: "Many rooms go live in the same second, then get events at a steady rate.",
  options: z.object({
    rooms: count.default(100),
    clients: count.default(50).describe("per room"),
    perSecond: amount.default(1).describe("events per second in each room"),
    bytes: count.default(200).describe("added to each event as padding"),
    seconds: amount.default(10),
    backlog: count.optional().describe("connections the kernel may queue, Node's default is 511"),
  }),
  run: ({ rooms, clients, perSecond, bytes, seconds, backlog }) =>
    Harness.run(backlog === undefined ? {} : { backlog }, async (harness) => {
      const before = await harness.server.call("memory", {});
      const connections = rooms * clients;
      await harness.server.call("usage", {}); // start counting here
      const failed = await harness.join({ group: "all", clients: connections, rooms });
      const arrival = await harness.take("all");
      const joining = await harness.server.call("usage", {});
      const clientsBusyJoining = await harness.clientsBusy();
      const after = await harness.server.call("memory", {});

      const plan = { rooms, perSecond, bytes };
      // Node compiles hot code as it runs. The first seconds measure that and not the server.
      await harness.server.call("broadcast", { ...plan, seconds: WARM_UP_SECONDS });
      await sleep(500);
      await harness.take("all");
      await harness.clientsBusy();

      const broadcast = await harness.server.call("broadcast", { ...plan, seconds });
      const clientsBusy = await harness.clientsBusy();
      await sleep(1000); // for what is still on its way
      const { latencies, drops } = await harness.take("all");
      const latency = summarize(latencies);
      const perConnection = (bytes: number) =>
        `${(bytes / (connections - failed) / 1024).toFixed(1)} KiB`;

      return {
        connections,
        "failed to join": failed,
        "socket open, ms": ms(summarize(arrival.openMs)),
        "in the room, ms": ms(summarize(arrival.joinMs)),
        "server busy, joining": percent(joining.busy),
        "server CPU per join, us": ((joining.cpuMs * 1000) / connections).toFixed(0),
        "busiest client process, joining": percent(clientsBusyJoining),
        "memory per connection, RSS": perConnection(after.rss - before.rss),
        "memory per connection, heap and external": perConnection(
          after.heapUsed + after.external - before.heapUsed - before.external,
        ),
        "deliveries per second, asked": rooms * perSecond * clients,
        "deliveries per second, done": Math.round(latency.count / (broadcast.tookMs / 1000)),
        "deliveries missing": broadcast.sent * clients - latency.count,
        disconnected: drops,
        "fan-out latency, ms": ms(latency),
        "server busy": percent(broadcast.busy),
        "server CPU per delivery, us": ((broadcast.cpuMs * 1000) / latency.count).toFixed(1),
        "busiest client process": percent(clientsBusy),
      };
    }),
});
