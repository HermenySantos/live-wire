import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { describeAdapter } from "../../server/test/adapter-contract.ts";
import { cluster } from "../../server/test/cluster.ts";
import { itSharesRooms } from "../../server/test/cluster-contract.ts";
import { type RedisAdapterOptions, redisAdapter } from "../src/index.ts";
import { RedisProcess, skipRedis } from "./redis-process.ts";

describe.skipIf(skipRedis)("rooms on several servers", () => {
  let redis: RedisProcess;
  const adapter = (options: Partial<RedisAdapterOptions> = {}) =>
    redisAdapter({ url: redis.url, ...options });
  const servers = cluster(adapter);
  const { start, join, stop } = servers;

  beforeAll(async () => {
    redis = await RedisProcess.start();
  });
  beforeEach(() => redis.command("FLUSHALL"));
  afterEach(stop);
  afterAll(() => redis?.remove());

  describeAdapter("redisAdapter", () => adapter({ renewEveryMs: 100 }));
  itSharesRooms(servers);

  it("keeps a room while any server has members, then for the grace period", async () => {
    const options = () => ({ roomGraceMs: 100, adapter: adapter({ renewEveryMs: 100 }) });
    const [a, b] = await Promise.all([start(options()), start(options())]);
    const ann = await join(a);
    const { client } = await join(b);
    const epoch = client.epoch("r");
    await a.broadcast("r", "chat", "one");
    ann.client.close();
    await sleep(600);
    expect((await join(a)).client.epoch("r")).toBe(epoch);

    await stop();
    await sleep(600);
    expect(await redis.command("KEYS", "*")).toEqual([]);
    expect((await join(await start(options()))).client.epoch("r")).not.toBe(epoch);
  });

  it("keeps applications with different prefixes apart", async () => {
    const a = await start({ adapter: adapter({ prefix: "a" }) });
    const b = await start({ adapter: adapter({ prefix: "b" }) });
    const [ann, bob] = [await join(a), await join(b)];
    await a.broadcast("r", "chat", "for a");
    expect(await b.broadcast("r", "chat", "for b")).toBe(1);
    await expect.poll(() => bob.heard).toEqual(["1:for b"]);
    expect(ann.heard).toEqual(["1:for a"]);
  });
});
