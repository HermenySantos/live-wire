import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, it } from "vitest";
import { cluster } from "../../server/test/cluster.ts";
import { redisAdapter } from "../src/index.ts";
import { RedisProcess, skipRedis } from "./redis-process.ts";

// In a file of its own, because it has to wait and files run side by side.
describe.skipIf(skipRedis)("a quiet server", () => {
  let redis: RedisProcess;
  const { start, stop, errors } = cluster(() => redisAdapter({ url: redis.url }));

  afterEach(async () => {
    await stop();
    await redis?.remove();
  });

  it("keeps its connections, though a silent one is replaced after 15 seconds", async () => {
    redis = await RedisProcess.start();
    await start();
    const connected = async () =>
      Number(
        /total_connections_received:(\d+)/.exec(String(await redis.command("INFO", "stats")))?.[1],
      );
    const before = await connected();
    await sleep(17_000);
    // Only the connection that asks the second time was added.
    expect(await connected()).toBe(before + 1);
    expect(errors).toEqual([]);
  }, 25_000);
});
