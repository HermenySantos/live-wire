import { createLiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

const events = defineEvents({ note: z.number() });
type Events = typeof events.schemas;

const HEARTBEAT_MS = 200;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("heartbeats, over real sockets", () => {
  const cleanups: Array<() => unknown> = [];
  let server: LiveWireServer<Events>;
  let url: string;

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function start(options: Partial<LiveWireServerOptions<Events>> = {}) {
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      heartbeatMs: HEARTBEAT_MS,
      ...options,
    });
    url = `ws://127.0.0.1:${server.port}`;
    cleanups.push(() => server.close());
  }

  /** A client that sends no pings of its own unless asked to. */
  function connect(heartbeatMs = 60_000) {
    const sockets: WebSocket[] = [];
    class TrackedSocket extends WebSocket {
      constructor(address: string, protocols: string[]) {
        super(address, protocols);
        sockets.push(this);
      }
    }
    const client = createLiveWireClient({
      url,
      events,
      WebSocket: TrackedSocket,
      heartbeatMs,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    cleanups.push(() => {
      client.close();
      for (const socket of sockets) socket.terminate();
    });
    const notes: number[] = [];
    client.on("note", (n) => notes.push(n));
    const states: string[] = [];
    client.onStatus(({ state }) => states.push(state));
    return {
      client,
      notes,
      states,
      socket: () => sockets.at(-1),
      /** Lose the network without either end being told. */
      vanish: () => sockets.at(-1)?.pause(),
    };
  }

  it("drops a connection that has gone silent, and takes it out of its rooms", async () => {
    await start();
    const alive = connect();
    const dead = connect();
    await Promise.all([alive.client.join("r"), dead.client.join("r")]);
    expect(server.roomSize("r")).toBe(2);
    dead.vanish();

    await expect.poll(() => server.roomSize("r"), { timeout: 3000 }).toBe(1);
    expect(server.metrics()).toMatchObject({ connections: 1, deadDisconnects: 1 });
    expect(alive.states).toEqual(["open"]);
  });

  it("keeps a connection that only listens", async () => {
    await start();
    const { client, states } = connect();
    await client.join("r");
    await sleep(HEARTBEAT_MS * 4);
    expect(states).toEqual(["open"]);
    expect(server.metrics()).toMatchObject({ connections: 1, deadDisconnects: 0 });
  });

  it("does not blame a connection for a hook that takes longer than a heartbeat", async () => {
    await start({
      onJoin: async () => {
        await sleep(HEARTBEAT_MS * 4);
        return true;
      },
    });
    const { client, states } = connect();
    await client.join("r");
    await sleep(HEARTBEAT_MS * 2);
    expect(states).toEqual(["open"]);
    expect(server.metrics().deadDisconnects).toBe(0);
  });

  it("drops nobody after the server itself was stuck", async () => {
    await start();
    const { client, states, socket } = connect();
    await client.join("r");
    // `ws` has sent the answer when it reports the ping. The next check is then overdue before
    // the server, which is in this process too, gets to read that answer.
    socket()?.once("ping", () => {
      const until = performance.now() + HEARTBEAT_MS * 2;
      while (performance.now() < until);
    });
    await sleep(HEARTBEAT_MS * 5);
    expect(states).toEqual(["open"]);
    expect(server.metrics().deadDisconnects).toBe(0);
  });

  it("lets a client notice a silent server, reconnect and catch up", async () => {
    await start({ heartbeatMs: 60_000 });
    const { client, notes, states, vanish } = connect(100);
    await client.join("r");
    await server.broadcast("r", "note", 1);
    await expect.poll(() => notes).toEqual([1]);
    vanish();
    await server.broadcast("r", "note", 2);

    await expect.poll(() => notes, { timeout: 3000 }).toEqual([1, 2]);
    expect(states).toEqual(["open", "reconnecting", "open"]);
  });

  it("keeps a client in a quiet room connected through its own pings", async () => {
    await start({ heartbeatMs: 60_000 });
    const { client, states } = connect(HEARTBEAT_MS);
    const errors: string[] = [];
    client.onError(({ code }) => errors.push(code));
    await client.join("r");
    await sleep(HEARTBEAT_MS * 4);
    expect(states).toEqual(["open"]);
    expect(errors).toEqual([]);
  });

  it("refuses a heartbeat that would never or always fire", async () => {
    // setInterval turns anything above 2^31 - 1 into 1 ms.
    for (const heartbeatMs of [0, -1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 31]) {
      await expect(createLiveWireServer({ events, heartbeatMs })).rejects.toThrow(RangeError);
    }
  });
});
