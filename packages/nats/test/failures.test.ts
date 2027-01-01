import type { IncomingMessage } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { cluster } from "../../server/test/cluster.ts";
import { natsAdapter } from "../src/index.ts";
import { NatsProcess, skipNats, startProxy } from "./nats-process.ts";

const userOf = ({ url }: IncomingMessage) => url?.split("user=")[1];

const numbers = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, i) => `${from + i}:${from + i}`);

describe.skipIf(skipNats)("when NATS fails", { timeout: 30_000 }, () => {
  let nats: NatsProcess;
  const { start, connect, join, stop, errors } = cluster(() => natsAdapter({ servers: nats.url }));

  beforeEach(async () => {
    nats = await NatsProcess.start();
  });
  afterEach(async () => {
    await stop();
    await nats.remove();
  });

  it("loses no event when a server's connection drops", async () => {
    const a = await start();
    const proxy = await startProxy(nats.port);
    const b = await start({ adapter: natsAdapter({ servers: proxy.url }) });
    const ann = await join(b);
    for (let n = 1; n <= 300; n++) {
      if (n % 100 === 0) proxy.drop();
      await a.broadcast("r", "chat", String(n));
    }
    await expect.poll(() => ann.heard.length, { timeout: 5000 }).toBe(300);
    expect(ann.heard).toEqual(numbers(1, 300));
    expect(ann.resyncs).toEqual([]);
    proxy.close();
  });

  it("learns what happened to the queue while a server was cut off", async () => {
    const a = await start();
    const proxy = await startProxy(nats.port);
    const b = await start({ adapter: natsAdapter({ servers: proxy.url }) });
    const [here, there] = [await join(a, "mod"), await join(b, "mod")];
    for (const text of ["x", "y", "z"]) here.client.emit("r", "question", text);
    await expect.poll(there.waiting).toEqual(["x", "y", "z"]);

    proxy.cut();
    here.client.approve("r", here.find("x"));
    here.client.reject("r", here.find("y"));
    here.client.emit("r", "question", "new");
    await expect.poll(here.waiting).toEqual(["z", "new"]);
    expect(there.waiting()).toEqual(["x", "y", "z"]);
    proxy.heal();
    await expect.poll(there.waiting, { timeout: 5000 }).toEqual(["z", "new"]);
    expect(there.heard).toEqual(["1:x"]);
    proxy.close();
  });

  it("goes on where it was when NATS restarts", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, mod] = [await join(a), await join(b, "mod")];
    ann.client.emit("r", "question", "kept");
    await a.broadcast("r", "chat", "1");
    await expect.poll(mod.waiting).toEqual(["kept"]);
    await nats.crash();
    await nats.run();
    const again = () => b.broadcast("r", "chat", "2").catch(() => 0);
    await expect.poll(again, { timeout: 10_000 }).toBe(2);
    await expect.poll(() => ann.heard).toEqual(numbers(1, 2));
    expect(ann.resyncs).toEqual([]);
    expect(mod.waiting()).toEqual(["kept"]);
  });

  it("keeps a room whose time ran out while NATS was away", async () => {
    const adapter = natsAdapter({ servers: nats.url, renewEveryMs: 100 });
    const a = await start({ roomGraceMs: 100, adapter });
    const ann = await join(a);
    const epoch = ann.client.epoch("r");
    await a.broadcast("r", "chat", "1");
    await nats.crash();
    await sleep(1500); // its entry lives for a second
    await nats.run();
    const again = () => a.broadcast("r", "chat", "2").catch(() => 0);
    await expect.poll(again, { timeout: 10_000 }).toBe(2);
    expect(ann.client.epoch("r")).toBe(epoch);
    expect(ann.resyncs).toEqual([]);
  });

  it("tells members to resync when NATS comes back empty, without a reconnect", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, mod] = [await join(a), await join(b, "mod")];
    const epoch = ann.client.epoch("r");
    ann.client.emit("r", "question", "lost");
    await a.broadcast("r", "chat", "1");
    await expect.poll(mod.waiting).toEqual(["lost"]);

    await nats.crash();
    await nats.wipe();
    await nats.run();
    await expect.poll(() => [ann.resyncs, mod.resyncs], { timeout: 10_000 }).toEqual([[0], [0]]);
    expect(ann.client.epoch("r")).not.toBe(epoch);
    expect(mod.client.epoch("r")).toBe(ann.client.epoch("r"));
    expect(mod.waiting()).toEqual([]);
    expect(mod.client.isModerator("r")).toBe(true);
    expect(await b.broadcast("r", "chat", "again")).toBe(1);
    await expect.poll(() => ann.heard).toEqual(["1:1", "1:again"]);
    expect(ann.client.status.state).toBe("open");
  });

  it("starts a new epoch when NATS comes back with an old copy", async () => {
    const a = await start();
    const ann = await join(a);
    await a.broadcast("r", "chat", "1");
    await nats.crash();
    const restore = await nats.copy();
    await nats.run();
    await expect
      .poll(() => a.broadcast("r", "chat", "2").catch(() => 0), { timeout: 5000 })
      .toBe(2);
    await a.broadcast("r", "chat", "3");
    await expect.poll(() => ann.heard).toEqual(numbers(1, 3));

    await nats.crash();
    await restore();
    await nats.run(); // it is at seq 1, so the next event would be a second number 2
    await expect.poll(() => ann.resyncs, { timeout: 10_000 }).toEqual([0]);
    await a.broadcast("r", "chat", "new");
    await expect.poll(() => ann.heard.at(-1)).toBe("1:new");
  });

  it("creates a lost room again for the next event, without waiting for a renewal", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, bob] = [await join(a), await join(b)];
    await a.broadcast("r", "chat", "1");
    await nats.deleteStreams();
    ann.client.emit("r", "chat", "2");
    await expect.poll(() => ann.heard).toEqual(["1:1", "1:2"]);
    // Whether bob hears it or is told to resync past it, he is not left behind.
    await expect.poll(() => bob.client.lastSeq("r")).toBe(1);
    expect(bob.client.epoch("r")).toBe(ann.client.epoch("r"));
    expect(bob.resyncs).toHaveLength(1);
  });

  it("refuses emits and holds joins while NATS is away", async () => {
    const a = await start();
    const ann = await join(a);
    await nats.crash();
    ann.client.emit("r", "chat", "lost");
    await expect.poll(() => ann.codes).toEqual(["unavailable"]);
    await expect(a.broadcast("r", "chat", "lost")).rejects.toThrow();
    const bob = connect(a);
    const joined = bob.client.join("other");
    await sleep(300);
    expect(bob.heard).toEqual([]);

    await nats.run();
    expect(await joined).toEqual({ seq: 0 });
    expect(errors.length).toBeGreaterThan(0);
  });

  it("gives up on a NATS that has stopped answering, and recovers", async () => {
    const a = await start();
    const ann = await join(a);
    await a.broadcast("r", "chat", "first");
    await nats.freeze();
    try {
      ann.client.emit("r", "chat", "stuck");
      await expect.poll(() => ann.codes, { timeout: 8000 }).toEqual(["unavailable"]);
    } finally {
      nats.thaw();
    }
    // The answer said that it may not have happened. Here it did, once NATS woke up.
    await expect.poll(() => ann.heard).toEqual(["1:first", "2:stuck"]);
    ann.client.emit("r", "chat", "fine");
    await expect.poll(() => ann.heard).toEqual(["1:first", "2:stuck", "3:fine"]);
  });

  it("removes a person once a server that was cut off is back", async () => {
    const options = { identify: userOf };
    const a = await start(options);
    const proxy = await startProxy(nats.port);
    const b = await start({ ...options, adapter: natsAdapter({ servers: proxy.url }) });
    const [ann, bob] = [await join(b), await join(b, "bob")];
    proxy.cut();
    await a.removePerson("r", "ann");
    await sleep(200);
    expect(ann.codes).toEqual([]);
    proxy.heal();
    await expect.poll(() => ann.codes, { timeout: 5000 }).toEqual(["join_forbidden"]);
    expect(bob.codes).toEqual([]);
    proxy.close();
  });

  it("says so if other servers cannot be told of a removal, and works after NATS lost everything", async () => {
    const options = { identify: userOf };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const [phone, laptop] = [await join(a), await join(b)];
    await laptop.client.join("other");
    // The new stream will have as many as the servers have read from the old one.
    await a.removePerson("other", "ann");
    await expect.poll(() => laptop.codes).toEqual(["join_forbidden"]);
    await nats.crash();
    await expect(a.removePerson("r", "ann")).rejects.toThrow();
    await expect.poll(() => phone.codes).toEqual(["join_forbidden"]);
    await nats.wipe();
    await nats.run();
    const again = () => a.removePerson("r", "ann").then(() => "told", String);
    await expect.poll(again, { timeout: 10_000 }).toBe("told");
    const twice = ["join_forbidden", "join_forbidden"];
    await expect.poll(() => laptop.codes, { timeout: 5000 }).toEqual(twice);
  });
});
