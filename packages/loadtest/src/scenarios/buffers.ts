import { z } from "zod";
import { frameBytes } from "../events.ts";
import { Harness } from "../harness.ts";
import { count, mib, scenario } from "../scenario.ts";

const EVENTS_AT_ONCE = 50;

export const buffers = scenario({
  about: "What the replay buffers of many busy rooms cost in memory.",
  options: z.object({
    rooms: count.default(500),
    events: count.default(1000).describe("broadcast to each room"),
    bytes: count.default(200).describe("added to each event as padding"),
  }),
  run: ({ rooms, events, bytes }) =>
    Harness.run({}, async (harness) => {
      await harness.join({ group: "all", clients: rooms, rooms });
      const before = await harness.server.call("memory", {});
      for (let sent = 0; sent < events; sent += EVENTS_AT_ONCE) {
        const count = Math.min(EVENTS_AT_ONCE, events - sent);
        await harness.server.call("burst", { rooms, count, bytes });
      }
      const after = await harness.server.call("memory", {});
      const perRoom = (after.heapUsed - before.heapUsed) / rooms;
      return {
        "event size, bytes": frameBytes(bytes),
        "frames per room, MiB": mib(frameBytes(bytes) * Math.min(events, 1000)),
        "heap per room, MiB": mib(perRoom),
        "heap for all rooms, MiB": mib(after.heapUsed - before.heapUsed),
      };
    }),
});
