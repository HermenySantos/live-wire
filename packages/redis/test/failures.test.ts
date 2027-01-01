import type { IncomingMessage } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { cluster } from "../../server/test/cluster.ts";
import { redisAdapter } from "../src/index.ts";
import { RedisProcess, skipRedis } from "./redis-process.ts";

const userOf = ({ url }: IncomingMessage) => url?.split("user=")[1];

const numbers = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, i) => `${from + i}:${from + i}`);

describe.skipIf(skipRedis)("when Redis fails", { timeout: 30_000 }, () => {
  let redis: RedisProcess;
  const { start, connect, join, stop, errors } = cluster(() => redisAdapter({ url: redis.url }));

  beforeEach(async () => {
    redis = await RedisProcess.start();
  });
  afterEach(async () => {
    await stop();
    await redis.remove();
  });

  it("loses no event when a server's subscription drops", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(b);
    for (let n = 1; n <= 300; n++) {
      if (n % 60 === 0) await redis.command("CLIENT", "KILL", "TYPE", "pubsub");
      await a.broadcast("r", "chat", String(n));
    }
    await expect.poll(() => ann.heard.length, { timeout: 5000 }).toBe(300);
    expect(ann.heard).toEqual(numbers(1, 300));
    expect(ann.resyncs).toEqual([]);
  });

  it("tells members to resync when Redis comes back empty, without a reconnect", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, mod] = [await join(a), await join(b, "mod")];
    const epoch = ann.client.epoch("r");
    ann.client.emit("r", "question", "lost");
    await a.broadcast("r", "chat", "1");
    await expect.poll(mod.waiting).toEqual(["lost"]);

    await redis.crash();
    await redis.run();
    await expect.poll(() => [ann.resyncs, mod.resyncs], { timeout: 10_000 }).toEqual([[0], [0]]);
    expect(ann.client.epoch("r")).not.toBe(epoch);
    expect(mod.client.epoch("r")).toBe(ann.client.epoch("r"));
    expect(mod.waiting()).toEqual([]);
    expect(mod.client.isModerator("r")).toBe(true);
    expect(await b.broadcast("r", "chat", "again")).toBe(1);
    await expect.poll(() => ann.heard).toEqual(["1:1", "1:again"]);
    expect(ann.client.status.state).toBe("open");
  });

  it("starts a new epoch when Redis comes back with an old copy", async () => {
    const a = await start();
    const ann = await join(a);
    await a.broadcast("r", "chat", "1");
    await redis.command("SAVE");
    await a.broadcast("r", "chat", "2");
    await a.broadcast("r", "chat", "3");
    await expect.poll(() => ann.heard).toEqual(numbers(1, 3));

    await redis.crash();
    await redis.run(); // it is at seq 1, so the next event would be a second number 2
    await expect.poll(() => ann.resyncs, { timeout: 10_000 }).toEqual([0]);
    await a.broadcast("r", "chat", "new");
    await expect.poll(() => ann.heard.at(-1)).toBe("1:new");
  });

  it("creates a lost room again for the next event, without waiting for a renewal", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, bob] = [await join(a), await join(b)];
    await a.broadcast("r", "chat", "1");
    await redis.command("FLUSHALL");
    ann.client.emit("r", "chat", "2");
    await expect.poll(() => ann.heard).toEqual(["1:1", "1:2"]);
    // Whether bob hears it or is told to resync past it, he is not left behind.
    await expect.poll(() => bob.client.lastSeq("r")).toBe(1);
    expect(bob.client.epoch("r")).toBe(ann.client.epoch("r"));
    expect(bob.resyncs).toHaveLength(1);
  });

  it("refuses emits and holds joins while Redis is away", async () => {
    const a = await start();
    const ann = await join(a);
    await redis.crash();
    ann.client.emit("r", "chat", "lost");
    await expect.poll(() => ann.codes).toEqual(["unavailable"]);
    await expect(a.broadcast("r", "chat", "lost")).rejects.toThrow();
    const bob = connect(a);
    const joined = bob.client.join("other");
    await sleep(300);
    expect(bob.heard).toEqual([]);

    await redis.run();
    expect(await joined).toEqual({ seq: 0 });
    expect(errors.length).toBeGreaterThan(0);
  });

  it("gives up on a Redis that has stopped answering, and recovers", async () => {
    const a = await start();
    const ann = await join(a);
    await a.broadcast("r", "chat", "first");
    await redis.freeze();
    try {
      ann.client.emit("r", "chat", "stuck");
      await expect.poll(() => ann.codes, { timeout: 8000 }).toEqual(["unavailable"]);
    } finally {
      redis.thaw();
    }
    // The answer said that it may not have happened. Here it did, once Redis woke up.
    await expect.poll(() => ann.heard).toEqual(["1:first", "2:stuck"]);
    ann.client.emit("r", "chat", "fine");
    await expect.poll(() => ann.heard).toEqual(["1:first", "2:stuck", "3:fine"]);
  });

  it("removes a person once a server that missed it is back", async () => {
    const b = await start({ identify: userOf });
    const [ann, bob] = [await join(b), await join(b, "bob")];
    // Written down by another server, and the message about it is lost.
    const entry = ["from", "another", "roomId", "r", "person", "ann"];
    await redis.command("XADD", "live-wire:removals", "*", ...entry);
    await sleep(200);
    expect(ann.codes).toEqual([]);
    await redis.command("CLIENT", "KILL", "TYPE", "pubsub");
    await expect.poll(() => ann.codes, { timeout: 5000 }).toEqual(["join_forbidden"]);
    expect(bob.codes).toEqual([]);
  });

  it("says so if other servers cannot be told of a removal, and works after Redis lost everything", async () => {
    const options = { identify: userOf };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const [phone, laptop] = [await join(a), await join(b)];
    await a.removePerson("other", "ann");
    await redis.crash();
    await expect(a.removePerson("r", "ann")).rejects.toThrow();
    await expect.poll(() => phone.codes).toEqual(["join_forbidden"]);
    await redis.run();
    const again = () => a.removePerson("r", "ann").then(() => "told", String);
    await expect.poll(again, { timeout: 10_000 }).toBe("told");
    await expect.poll(() => laptop.codes, { timeout: 5000 }).toEqual(["join_forbidden"]);
  });
});
