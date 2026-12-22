import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { describeAdapter } from "../../server/test/adapter-contract.ts";
import { redisAdapter } from "../src/index.ts";
import { RedisProcess, skipRedis } from "./redis-process.ts";
import { cluster } from "./servers.ts";

describe.skipIf(skipRedis)("rooms on several servers", () => {
  let redis: RedisProcess;
  const { start, connect, join, stop, errors } = cluster(() => redis.url);

  beforeAll(async () => {
    redis = await RedisProcess.start();
  });
  beforeEach(() => redis.command("FLUSHALL"));
  afterEach(stop);
  afterAll(() => redis?.remove());

  describeAdapter("redisAdapter", () => redisAdapter({ url: redis.url, renewEveryMs: 100 }));

  it("gives everyone the same order while clients on every server emit", async () => {
    const servers = await Promise.all([start(), start(), start()]);
    const members = await Promise.all([...servers, ...servers].map((server) => join(server)));
    members.forEach(({ client }, sender) => {
      for (let n = 0; n < 50; n++) client.emit("r", "chat", `${sender}-${n}`);
    });
    const [first, ...others] = members;
    await expect.poll(() => first?.heard.length).toBe(300);
    for (const { heard } of others) await expect.poll(() => heard).toEqual(first?.heard);
    const seqs = first?.heard.map((line) => Number.parseInt(line, 10));
    expect(seqs).toEqual(Array.from({ length: 300 }, (_, i) => i + 1));
    // Each sender's own events are in the order it sent them.
    for (let sender = 0; sender < members.length; sender++) {
      const own = first?.heard.map((line) => line.split(":")[1] ?? "");
      expect(own?.filter((text) => text.startsWith(`${sender}-`))).toEqual(
        Array.from({ length: 50 }, (_, n) => `${sender}-${n}`),
      );
    }
    expect(errors).toEqual([]);
  });

  it("replays what a client missed when it comes back to another server", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(a);
    await a.broadcast("r", "chat", "one");
    await expect.poll(() => ann.heard).toEqual(["1:one"]);
    const position = { sinceSeq: ann.client.lastSeq("r"), epoch: ann.client.epoch("r") ?? "" };
    ann.client.close();
    // Nobody is in the room on b yet, and it can still be broadcast to from there.
    expect(await b.broadcast("r", "chat", "two")).toBe(2);
    expect(await b.broadcast("r", "chat", "three")).toBe(3);

    const back = connect(b);
    await back.client.join("r", position);
    await expect.poll(() => back.heard).toEqual(["2:two", "3:three"]);
    expect(back.resyncs).toEqual([]);
  });

  it("shares the moderation queue, and lets one decision win", async () => {
    const log: unknown[] = [];
    const options = {
      onModeration: ({ action, data, submittedBy }: Record<string, unknown>) =>
        log.push([action, data, submittedBy !== undefined]) as never,
    };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const [ann, one, two] = [await join(a), await join(a, "mod"), await join(b, "mod")];
    for (const text of ["x", "y"]) ann.client.emit("r", "question", text);
    await expect.poll(one.waiting).toEqual(["x", "y"]);
    await expect.poll(two.waiting).toEqual(["x", "y"]);

    one.client.approve("r", one.find("x"));
    two.client.approve("r", two.find("x"));
    await expect.poll(() => [...one.codes, ...two.codes]).toEqual(["not_pending"]);
    two.client.approve("r", two.find("y"));
    await expect.poll(() => ann.heard).toEqual(["1:x", "2:y"]);
    await expect.poll(one.waiting).toEqual([]);
    await expect.poll(two.waiting).toEqual([]);
    await expect.poll(() => log.length).toBe(4);
    // Only the server that holds the sender's connection knows who it was.
    expect(log).toContainEqual(["submitted", "y", true]);
    expect(log).toContainEqual(["approved", "y", false]);
  });

  it("shows a moderator who joins late what was submitted on another server", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(a);
    for (const text of ["x", "y", "z"]) ann.client.emit("r", "question", text);
    // A second emit is only accepted after the first, so after this one all three are in.
    ann.client.emit("r", "chat", "done");
    await expect.poll(() => ann.heard).toEqual(["1:done"]);
    const mod = await join(b, "mod");
    await expect.poll(mod.waiting).toEqual(["x", "y", "z"]);
  });

  it("keeps a room while any server has members, then for the grace period", async () => {
    const options = { roomGraceMs: 100, redis: { renewEveryMs: 100 } };
    const [a, b] = await Promise.all([start(options), start(options)]);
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
    expect((await join(await start(options))).client.epoch("r")).not.toBe(epoch);
  });

  it("keeps applications with different prefixes apart", async () => {
    const a = await start({ redis: { prefix: "a" } });
    const b = await start({ redis: { prefix: "b" } });
    const [ann, bob] = [await join(a), await join(b)];
    await a.broadcast("r", "chat", "for a");
    expect(await b.broadcast("r", "chat", "for b")).toBe(1);
    await expect.poll(() => bob.heard).toEqual(["1:for b"]);
    expect(ann.heard).toEqual(["1:for a"]);
  });
});
