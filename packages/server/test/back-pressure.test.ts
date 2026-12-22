import { createLiveWireClient, type LiveWireClient, type ResyncNeeded } from "@live-wire/client";
import { CLOSE_SLOW_CONSUMER, defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
  type RejoinReport,
} from "../src/index.ts";

const numbered = z.object({ n: z.number().int(), pad: z.string() });
const events = defineEvents(
  { chat: numbered, score: numbered, reaction: numbered },
  { score: { delivery: "latest-wins" }, reaction: { delivery: "drop" } },
);
type Events = typeof events.schemas;
type Name = keyof Events;

const HIGH_WATER_MARK = 256 * 1024;
const PAD = "x".repeat(16 * 1024);

describe("back-pressure with real sockets", () => {
  const cleanups: Array<() => unknown> = [];
  let server: LiveWireServer<Events>;
  let rejoins: RejoinReport[];

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function start(options: Partial<LiveWireServerOptions<Events>> = {}) {
    rejoins = [];
    server = await createLiveWireServer({
      events,
      port: 0,
      host: "127.0.0.1",
      highWaterMarkBytes: HIGH_WATER_MARK,
      onRejoin: (report) => rejoins.push(report),
      ...options,
    });
    cleanups.push(() => server.close());
  }

  /** A real client whose sockets the test can stop reading from, like a stalled phone. */
  async function joinStage() {
    const sockets: WebSocket[] = [];
    const closeCodes: number[] = [];
    class TrackedSocket extends WebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
        this.on("close", (code) => closeCodes.push(code));
      }
    }
    const client: LiveWireClient<Events> = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket: TrackedSocket,
      reconnect: { baseDelayMs: 10, maxDelayMs: 50 },
    });
    cleanups.push(() => client.close());
    const seen: Array<[Name, number]> = [];
    const resyncs: ResyncNeeded[] = [];
    for (const type of events.names) client.on(type, ({ n }) => seen.push([type, n]));
    client.onResync((resync) => resyncs.push(resync));
    await client.join("stage");
    return {
      client,
      seen,
      resyncs,
      closeCodes,
      stall: () => sockets.at(-1)?.pause(),
      resume: () => sockets.at(-1)?.resume(),
    };
  }

  const broadcast = (type: Name, n: number) => server.broadcast("stage", type, { n, pad: PAD });

  /**
   * Broadcast until `done`, yielding so that clients that do read can keep up. How many it
   * takes depends on the operating system's socket buffers.
   */
  async function broadcastUntil(type: Name, done: () => boolean): Promise<number> {
    let n = 0;
    while (!done()) {
      if (n > 5000) throw new Error("The connection never became slow");
      n += 1;
      broadcast(type, n);
      await new Promise((resolve) => setImmediate(resolve));
    }
    return n;
  }

  it("disconnects a slow client on must-deliver, and it catches up with nothing lost", async () => {
    await start();
    const fast = await joinStage();
    const slow = await joinStage();
    slow.stall();

    const sent = await broadcastUntil("chat", () => server.metrics().slowDisconnects > 0);
    broadcast("chat", sent + 1);
    const all = Array.from({ length: sent + 1 }, (_, i) => ["chat", i + 1]);

    // The fast client never noticed.
    await expect.poll(() => fast.seen.length).toBe(all.length);
    expect(fast.closeCodes).toEqual([]);
    expect(server.metrics().maxBufferedBytes).toBeLessThan(HIGH_WATER_MARK + 2 * PAD.length);

    slow.resume();
    await expect.poll(() => slow.seen.length, { timeout: 5000 }).toBe(all.length);
    expect(slow.seen).toEqual(all);
    expect(slow.closeCodes).toEqual([CLOSE_SLOW_CONSUMER]);
    expect(slow.resyncs).toEqual([]);
    expect(server.metrics().slowDisconnects).toBe(1);
  });

  it("gives a slow client the newest score only, without a disconnect or a replay", async () => {
    await start();
    const slow = await joinStage();
    slow.stall();

    let sent = await broadcastUntil("score", () => server.metrics().coalesced > 10);
    broadcast("reaction", 1);
    sent += 1;
    broadcast("score", sent);
    expect(server.metrics()).toMatchObject({ connections: 1, slowConnections: 1, dropped: 1 });

    slow.resume();
    await expect.poll(() => slow.seen.at(-1), { timeout: 5000 }).toEqual(["score", sent]);
    expect(slow.seen.length).toBeLessThan(sent);
    await expect.poll(() => server.metrics().slowConnections).toBe(0);

    // Live again, and the holes in seq did not trigger a replay.
    broadcast("chat", 1);
    await expect.poll(() => slow.seen.at(-1)).toEqual(["chat", 1]);
    expect(slow.closeCodes).toEqual([]);
    expect(rejoins).toEqual([]);
  });

  it("replays far more than the high-water mark without disconnecting the client", async () => {
    await start({ highWaterMarkBytes: 4 * PAD.length });
    const early = await joinStage();
    for (let n = 1; n <= 500; n++) {
      broadcast("score", n);
      await new Promise((resolve) => setImmediate(resolve));
    }
    early.client.close();

    const late = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket,
    });
    cleanups.push(() => late.close());
    const seqs: number[] = [];
    for (const type of events.names) late.on(type, (_data, { seq }) => seqs.push(seq));
    await late.join("stage", { sinceSeq: 0 });
    broadcast("chat", 1);

    await expect.poll(() => seqs.length, { timeout: 5000 }).toBe(501);
    expect(seqs).toEqual(Array.from({ length: 501 }, (_, i) => i + 1));
    expect(server.metrics().slowDisconnects).toBe(0);
  });

  it("refuses a high-water mark that is not a positive integer", async () => {
    for (const highWaterMarkBytes of [0, -1, Number.NaN]) {
      await expect(createLiveWireServer({ events, port: 0, highWaterMarkBytes })).rejects.toThrow(
        RangeError,
      );
    }
  });
});
