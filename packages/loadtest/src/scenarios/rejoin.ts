import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { roomName } from "../events.ts";
import { Harness } from "../harness.ts";
import { amount, amounts, count, percent, type Report, scenario } from "../scenario.ts";
import { summarize } from "../stats.ts";

const WARM_UP_SECONDS = 3;
/** The client's longest wait between two attempts is 10 seconds. */
const LAST_RETURN_SECONDS = 13;

const inSeconds = (ms: number) => `${(ms / 1000).toFixed(1)} s`;

export const rejoin = scenario({
  about: "Whole rooms lose their network at the same moment and come back after it returns.",
  options: z.object({
    outages: amounts.default([1, 5, 15, 25, 35]).describe("lengths in seconds"),
    sizes: amounts.default([1, 10, 50]).describe("clients per room"),
    rooms: count.default(20).describe("for each combination of outage and size"),
    perSecond: amount.default(1).describe("events per second in each room"),
    bytes: count.default(200).describe("added to each event as padding"),
    graceSeconds: amount.optional().describe("the server's roomGraceMs, in seconds"),
    bufferSize: count.optional().describe("the server's replayBufferSize"),
  }),
  run: ({ outages, sizes, rooms, perSecond, bytes, graceSeconds, bufferSize }) =>
    Harness.run(
      {
        ...(graceSeconds === undefined ? {} : { roomGraceMs: graceSeconds * 1000 }),
        ...(bufferSize === undefined ? {} : { replayBufferSize: bufferSize }),
      },
      async (harness) => {
        const groups = outages
          .flatMap((outage) => sizes.map((size) => ({ outage, size })))
          .map((group, i) => ({
            ...group,
            name: `${group.outage} s outage, ${group.size} per room`,
            firstRoom: i * rooms,
          }));
        await Promise.all(
          groups.map(({ name, size, firstRoom }) =>
            harness.join({ group: name, clients: size * rooms, rooms, firstRoom }),
          ),
        );
        const seconds = WARM_UP_SECONDS + Math.max(...outages) + LAST_RETURN_SECONDS;
        const plan = { rooms: groups.length * rooms, perSecond, bytes, seconds };
        const broadcasting = harness.server.call("broadcast", plan);
        await sleep(WARM_UP_SECONDS * 1000);
        await harness.clientsBusy(); // start counting here
        await Promise.all(groups.map(({ name, outage }) => harness.cut(name, outage * 1000)));
        const { busy } = await broadcasting;
        await sleep(1000);

        const report: Report = {};
        const rejoins = await harness.server.call("takeRejoins", {});
        for (const { name, size, firstRoom } of groups) {
          const names = new Set(Array.from({ length: rooms }, (_, i) => roomName(firstRoom + i)));
          const mine = rejoins.filter(({ roomId }) => names.has(roomId));
          const lost = new Set(mine.filter((r) => r.epochChanged).map((r) => r.roomId)).size;
          const replayed = mine.filter(({ outcome }) => outcome === "replayed");
          const { returnMs, catchUpMs } = await harness.take(name);

          const parts = [
            `${mine.length} of ${size * rooms} back`,
            `${lost} of ${rooms} rooms lost`,
            `${percent(replayed.length / mine.length)} replayed`,
            `back after p50 ${inSeconds(summarize(returnMs).p50)}, max ${inSeconds(summarize(returnMs).max)}`,
          ];
          if (replayed.length > 0) {
            const reach = replayed.map(({ missedForMs }) => missedForMs ?? 0);
            const { p50, max } = summarize([Float64Array.from(reach)]);
            parts.push(
              `replays reached back p50 ${inSeconds(p50)}, max ${inSeconds(max)}`,
              `at most ${Math.max(...replayed.map((r) => r.replayed))} events`,
              `caught up in p50 ${summarize(catchUpMs).p50.toFixed(1)} ms, max ${summarize(catchUpMs).max.toFixed(1)} ms`,
            );
          }
          report[name] = parts.join("; ");
        }
        report["server busy"] = percent(busy);
        report["busiest client process"] = percent(await harness.clientsBusy());
        return report;
      },
    ),
});
