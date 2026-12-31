import { setTimeout as sleep } from "node:timers/promises";
import { headers } from "@nats-io/transport-node";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  context,
  describeAdapter,
  record,
  say,
  submission,
} from "../../server/test/adapter-contract.ts";
import { cluster } from "../../server/test/cluster.ts";
import { itSharesRooms } from "../../server/test/cluster-contract.ts";
import { type NatsAdapterOptions, natsAdapter } from "../src/index.ts";
import { NatsProcess, skipNats } from "./nats-process.ts";

describe.skipIf(skipNats)("rooms on several servers", () => {
  let nats: NatsProcess;
  const adapter = (options: Partial<NatsAdapterOptions> = {}) =>
    natsAdapter({ servers: nats.url, ...options });
  const servers = cluster(adapter);
  const { start, join, stop, errors } = servers;

  beforeAll(async () => {
    nats = await NatsProcess.start();
  });
  beforeEach(() => nats.deleteStreams());
  afterEach(stop);
  afterAll(() => nats?.remove());

  describeAdapter("natsAdapter", () => adapter({ renewEveryMs: 100 }));
  describeAdapter("natsAdapter in memory", () => adapter({ renewEveryMs: 100, storage: "memory" }));
  itSharesRooms(servers);

  it("keeps a room while any server has members, then for the grace period", async () => {
    const options = () => ({ roomGraceMs: 100, adapter: adapter({ renewEveryMs: 100 }) });
    const [a, b] = await Promise.all([start(options()), start(options())]);
    const ann = await join(a);
    const { client } = await join(b);
    const epoch = client.epoch("r");
    await a.broadcast("r", "chat", "one");
    ann.client.close();
    // NATS counts a time to live in whole seconds.
    await sleep(1500);
    expect((await join(a)).client.epoch("r")).toBe(epoch);

    await stop();
    await sleep(1500);
    expect((await join(await start(options()))).client.epoch("r")).not.toBe(epoch);
    expect(errors).toEqual([]);
  });

  it("deletes the streams of expired rooms, and no others", async () => {
    const options = { roomGraceMs: 100, adapter: adapter({ renewEveryMs: 50 }) };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const mod = await join(a, "mod", "gone.1:x");
    mod.client.emit("gone.1:x", "question", "?");
    await expect.poll(mod.waiting).toEqual(["?"]);
    await expect.poll(() => nats.streams()).toHaveLength(3);
    mod.client.close();
    const { client } = await join(b, "ann", "kept");
    const kept = ["live-wire_rooms", `live-wire_events_kept_${client.epoch("kept")}`];
    await expect
      .poll(async () => (await nats.streams()).sort(), { timeout: 8000 })
      .toEqual(kept.sort());
    expect(errors).toEqual([]);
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

  it("agrees on one epoch when many servers open a new room at once", async () => {
    const open = async () => {
      const opened = await adapter()(context);
      return { opened, view: await opened.open("r", record().listener) };
    };
    const all = await Promise.all(Array.from({ length: 8 }, open));
    expect(new Set(all.map(({ view }) => view.epoch)).size).toBe(1);
    // The streams that lost the race are gone.
    expect(await nats.streams()).toHaveLength(2);
    await Promise.all(all.map(({ opened }) => opened.close()));
  });

  describe("sending to a room that is open on another server only", () => {
    // Long enough for an epoch to be remembered, which stops 5 seconds before the room may end.
    const options = { ...context, replayBufferSize: 100, roomGraceMs: 6000 };
    const open = () => adapter({ renewEveryMs: 500 })(options);

    /** Count how often anybody asks for the entry of a room while `action` runs. */
    const lookupsDuring = (action: () => Promise<void>) =>
      nats.use(async (connection) => {
        let lookups = 0;
        connection.subscribe("$JS.API.STREAM.MSG.GET.live-wire_rooms", {
          callback: () => {
            lookups += 1;
          },
        });
        await connection.flush();
        await action();
        await connection.flush();
        return lookups;
      });

    it("looks for the room once and not for every event", async () => {
      // No renewals, which look for the room too.
      const quiet = () => adapter({ renewEveryMs: 60_000 })(options);
      const [here, there] = [await quiet(), await quiet()];
      const { heard, listener } = record();
      await there.open("r", listener);
      const lookups = await lookupsDuring(async () => {
        for (let n = 1; n <= 20; n++) expect(await here.append("r", say(n))).toBe(n);
      });
      expect(lookups).toBe(1);
      await expect.poll(() => heard).toHaveLength(20);
      await Promise.all([here.close(), there.close()]);
    });

    it("notices that the room has ended, and that another server has opened it again", {
      timeout: 20_000,
    }, async () => {
      const [here, there] = [await open(), await open()];
      const { epoch } = await there.open("r", record().listener);
      expect(await here.append("r", say("old"))).toBe(1);
      there.release("r");
      // Send all the time, so that an epoch that is remembered for too long would be used.
      await expect.poll(() => here.append("r", say("old")), { timeout: 12_000 }).toBe(0);

      const { heard, listener } = record();
      const view = await there.open("r", listener);
      expect(view.epoch).not.toBe(epoch);
      // The streams of the old epoch are still there, and would take the event.
      expect(await nats.streams()).toContain(`live-wire_events_r_${epoch}`);
      expect(await here.append("r", say("new"))).toBe(1);
      await expect.poll(() => heard).toEqual(['1:chat:"new"']);
      await Promise.all([here.close(), there.close()]);
    });

    it("follows the room to a new epoch after its events were lost", async () => {
      const [here, there] = [await open(), await open()];
      const { heard, listener } = record();
      const view = await there.open("r", listener);
      const { epoch } = view;
      expect(await here.append("r", say("old"))).toBe(1);
      await nats.use(async (connection) => {
        await connection.request(`$JS.API.STREAM.DELETE.live-wire_events_r_${epoch}`);
      });
      await there.refresh("r");
      expect(view.epoch).not.toBe(epoch);
      expect(await here.append("r", say("new"))).toBe(1);
      await expect.poll(() => heard.at(-1)).toBe('1:chat:"new"');
      await Promise.all([here.close(), there.close()]);
    });

    it("answers 0 when the room is lost and nobody has it open", async () => {
      const [here, there] = [await open(), await open()];
      await there.open("r", record().listener);
      expect(await here.append("r", say(1))).toBe(1);
      await there.close();
      await nats.deleteStreams();
      expect(await here.append("r", say(2))).toBe(0);
      await here.close();
    });
  });

  it("completes an approval that another server did not get to finish", async () => {
    const [a, b] = [await adapter()(context), await adapter({ renewEveryMs: 500 })(context)];
    const { heard, listener } = record();
    const view = await b.open("r", listener);
    const viewOfA = await a.open("r", record().listener);
    await a.submit("r", submission("x"));
    await expect.poll(() => viewOfA.queue.size).toBe(1);
    // Do the first half of what `approve` does, and nothing more.
    await nats.use(async (connection) => {
      const status = headers();
      status.set("Live-Wire-Status", "approved");
      const body = JSON.stringify({ ...say("x"), ts: 9 });
      await connection.request(`live-wire.queue.r.${view.epoch}.x`, body, {
        headers: status,
        timeout: 1000,
      });
    });
    await expect
      .poll(() => heard, { timeout: 9000 })
      .toEqual(["pending", '1:chat:"x"', "approved x"]);
    expect(view.replay.timeOf(1)).toBe(9);
    await Promise.all([a.close(), b.close()]);
  });

  it("replays more events than fit in one read", async () => {
    const options = { ...context, replayBufferSize: 2500 };
    const [a, b] = [await adapter()(options), await adapter()(options)];
    await a.open("r", record().listener);
    await Promise.all(Array.from({ length: 2600 }, (_, n) => a.append("r", say(n))));
    const view = await b.open("r", record().listener);
    expect(view).toMatchObject({ seq: 2600 });
    expect(view.replay.oldestSeq).toBe(101);
    expect(JSON.parse(view.replay.get(101) ?? "").data).toBe(100);
    await Promise.all([a.close(), b.close()]);
  });

  it("refuses options that cannot work", async () => {
    expect(() => adapter({ prefix: "a.b" })).toThrow("prefix");
    expect(() => adapter({ renewEveryMs: 0 })).toThrow("renewEveryMs");
    // A single NATS server cannot keep three copies.
    await expect(start({ adapter: adapter({ replicas: 3 }) })).rejects.toThrow("replicas");
    await start();
    const other = start({ adapter: adapter({ storage: "memory" }) });
    await expect(other).rejects.toThrow("stream name already in use");
  });
});
