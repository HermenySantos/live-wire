import { setTimeout as sleep } from "node:timers/promises";
import { describe, expect, it } from "vitest";
import { skipNats } from "../../nats/test/nats-process.ts";
import { skipRedis } from "../../redis/test/redis-process.ts";
import { Harness } from "../src/harness.ts";
import { summarize } from "../src/stats.ts";

// Real processes and sockets, kept small. What the numbers are is up to the machine; these
// tests check that the harness counts what it says it counts.

const PROCESSES = 3;

describe("Harness", { timeout: 30_000 }, () => {
  it("spreads clients evenly over the rooms and counts every delivery", async () => {
    await Harness.run(
      {},
      async (harness) => {
        const failed = await harness.join({ group: "all", clients: 20, rooms: 10, overMs: 100 });
        expect(failed).toBe(0);
        const sizes = await harness.server.call("roomSizes", { rooms: 10 });
        expect(sizes).toEqual(Array(10).fill(2));

        const plan = { rooms: 10, perSecond: 20, bytes: 10, seconds: 0.5 };
        const { sent } = await harness.server.call("broadcast", plan);
        await sleep(200);
        const { latencies, openMs, joinMs, drops } = await harness.take("all");
        expect(sent).toBe(100);
        expect(summarize(latencies).count).toBe(200);
        expect(summarize(latencies).p50).toBeGreaterThan(0);
        expect(summarize(openMs).count).toBe(20);
        expect(summarize(joinMs).p50).toBeGreaterThan(summarize(openMs).p50);
        expect(drops).toBe(0);
      },
      PROCESSES,
    );
  });

  for (const [broker, skip] of [
    ["redis", skipRedis],
    ["nats", skipNats],
  ] as const) {
    it.skipIf(skip)(`spreads each room over several servers with ${broker}`, async () => {
      await Harness.run(
        { servers: 3, broker },
        async (harness) => {
          const failed = await harness.join({ group: "all", clients: 18, rooms: 2, overMs: 100 });
          expect(failed).toBe(0);
          for (const server of harness.servers) {
            expect(await server.call("roomSizes", { rooms: 2 })).toEqual([3, 3]);
          }
          const plan = { rooms: 2, perSecond: 30, bytes: 10, seconds: 1 };
          const broadcasts = await harness.broadcast(plan);
          expect(broadcasts.map(({ sent }) => sent)).toEqual([20, 20, 20]);
          await sleep(200);
          const { latencies } = await harness.take("all");
          expect(summarize(latencies).count).toBe(60 * 9);
          expect(harness.broker?.kind).toBe(broker);
        },
        1,
      );
    });
  }

  it("cuts one group off, brings it back and measures the replay", async () => {
    await Harness.run(
      {},
      async (harness) => {
        await harness.join({ group: "cut", clients: 6, rooms: 2, overMs: 0 });
        await harness.join({ group: "safe", clients: 6, rooms: 2, firstRoom: 2, overMs: 0 });
        const plan = { rooms: 4, perSecond: 20, bytes: 10, seconds: 4 };
        const broadcasting = harness.server.call("broadcast", plan);
        await sleep(300);
        await harness.cut("cut", 300);
        await broadcasting;
        await sleep(200);

        const cut = await harness.take("cut");
        const safe = await harness.take("safe");
        expect([cut.drops, safe.drops]).toEqual([6, 0]);
        // The clients wait up to 1, 2 and 4 seconds between attempts, so most are back by now.
        const back = summarize(cut.returnMs).count;
        expect(back).toBeGreaterThan(0);
        const rejoins = await harness.server.call("takeRejoins", {});
        expect(rejoins.length).toBe(back);
        for (const { outcome, missedForMs } of rejoins) {
          expect(outcome).toBe("replayed");
          expect(missedForMs).toBeGreaterThanOrEqual(200);
        }
        // Every client in the safe group got every event of its room exactly once.
        expect(summarize(safe.latencies).count).toBe(6 * 20 * 4);
      },
      PROCESSES,
    );
  });

  it("stalls a group until the server disconnects it", async () => {
    await Harness.run(
      { highWaterMarkBytes: 64 * 1024 },
      async (harness) => {
        await harness.join({ group: "stalled", clients: 3, rooms: 1, overMs: 0 });
        await harness.stall("stalled");
        // Enough to fill the kernel's buffers, which come before the server's own.
        const plan = { rooms: 1, perSecond: 400, bytes: 60_000, seconds: 1 };
        const { moments } = await harness.server.call("broadcast", plan);
        expect(moments.at(-1)?.slowDisconnects).toBe(3);
      },
      PROCESSES,
    );
  });

  it("reports an error in another process to the caller", async () => {
    const run = Harness.run({ highWaterMarkBytes: -1 }, async () => {}, 1);
    await expect(run).rejects.toThrow("highWaterMarkBytes must be a positive integer");
  });
});
