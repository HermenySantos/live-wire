import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { brokerKindSchema } from "../broker.ts";
import { Harness, sum } from "../harness.ts";
import { amount, count, mib, ms, percent, scenario } from "../scenario.ts";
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
    servers: count.default(1).describe("processes. More than one share their rooms"),
    adapter: z.enum(["memory", ...brokerKindSchema.options]).optional(),
    clientProcesses: count.optional(),
  }),
  run: ({ rooms, clients, perSecond, bytes, seconds, backlog, servers, ...rest }) => {
    const { adapter, clientProcesses } = rest;
    if (adapter === "memory" && servers > 1) throw new Error("Several servers need Redis or NATS");
    const options = {
      servers,
      ...(adapter === undefined || adapter === "memory" ? {} : { broker: adapter }),
      ...(backlog === undefined ? {} : { backlog }),
    };
    const test = async (harness: Harness) => {
      const usage = () => Promise.all(harness.servers.map((server) => server.call("usage", {})));
      const memory = async () => {
        const parts = await Promise.all(harness.servers.map((server) => server.call("memory", {})));
        return {
          rss: sum(parts.map(({ rss }) => rss)),
          heapAndExternal: sum(parts.map(({ heapUsed, external }) => heapUsed + external)),
        };
      };
      const before = await memory();
      const connections = rooms * clients;
      await usage(); // start counting here
      const failed = await harness.join({ group: "all", clients: connections, rooms });
      const arrival = await harness.take("all");
      const joining = await usage();
      const clientsBusyJoining = await harness.clientsBusy();
      const after = await memory();

      const plan = { rooms, perSecond, bytes };
      // Node compiles hot code as it runs. The first seconds measure that and not the server.
      await harness.broadcast({ ...plan, seconds: WARM_UP_SECONDS });
      await sleep(500);
      await harness.take("all");
      await harness.clientsBusy();

      const brokerBefore = (await harness.broker?.cpuMs()) ?? 0;
      await usage();
      const broadcasts = await harness.broadcast({ ...plan, seconds });
      const used = await usage();
      const brokerCpuMs = ((await harness.broker?.cpuMs()) ?? 0) - brokerBefore;
      const clientsBusy = await harness.clientsBusy();
      await sleep(1000); // for what is still on its way
      const { latencies, drops } = await harness.take("all");
      const latency = summarize(latencies);
      const sent = sum(broadcasts.map((broadcast) => broadcast.sent));
      const tookMs = Math.max(...broadcasts.map((broadcast) => broadcast.tookMs));
      const busiest = (parts: { busy: number }[]) =>
        percent(Math.max(...parts.map(({ busy }) => busy)));
      const cpuUs = (parts: { cpuMs: number }[]) => sum(parts.map(({ cpuMs }) => cpuMs)) * 1000;
      const perConnection = (bytes: number) =>
        `${(bytes / (connections - failed) / 1024).toFixed(1)} KiB`;

      return {
        connections,
        "failed to join": failed,
        "socket open, ms": ms(summarize(arrival.openMs)),
        "in the room, ms": ms(summarize(arrival.joinMs)),
        "busiest server, joining": busiest(joining),
        "server CPU per join, us": (cpuUs(joining) / connections).toFixed(0),
        "busiest client process, joining": percent(clientsBusyJoining),
        "memory per connection, RSS": perConnection(after.rss - before.rss),
        "memory per connection, heap and external": perConnection(
          after.heapAndExternal - before.heapAndExternal,
        ),
        "deliveries per second, asked": rooms * perSecond * clients,
        "deliveries per second, done": Math.round(latency.count / (tookMs / 1000)),
        "deliveries missing": sent * clients - latency.count,
        disconnected: drops,
        "fan-out latency, ms": ms(latency),
        "busiest server": busiest(used),
        "server CPU per delivery, us": (cpuUs(used) / latency.count).toFixed(1),
        "busiest client process": percent(clientsBusy),
        ...(harness.broker
          ? {
              "broker, of one core": percent(brokerCpuMs / tookMs),
              "broker CPU per event, us": ((brokerCpuMs * 1000) / sent).toFixed(1),
              "broker memory, MiB": mib(await harness.broker.rssBytes()),
            }
          : {}),
      };
    };
    return Harness.run(options, test, clientProcesses);
  },
});
