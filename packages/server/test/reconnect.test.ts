import { createServer, type Server as HttpServer } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import {
  type ConnectionStatus,
  createLiveWireClient,
  type LiveWireClient,
  type ResyncNeeded,
} from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({ tick: z.object({ n: z.number().int() }) });
type Events = typeof events.schemas;

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A live-wire server on an HTTP server we own, so tests can cut its TCP sockets. */
async function startHost(port = 0) {
  const http: HttpServer = createServer();
  const sockets = new Set<Socket>();
  http.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => http.listen(port, "127.0.0.1", resolve));
  const server: LiveWireServer<Events> = await createLiveWireServer({ events, server: http });
  return {
    server,
    port: (http.address() as AddressInfo).port,
    /** Reset every connection, as a crashed proxy would. No WebSocket close handshake. */
    kill() {
      for (const socket of sockets) socket.resetAndDestroy();
    },
    async stop() {
      await server.close();
      await new Promise((resolve) => http.close(resolve));
    },
  };
}

describe("reconnect with real sockets", () => {
  const cleanups: Array<() => unknown> = [];

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  function connect(port: number) {
    const client: LiveWireClient<Events> = createLiveWireClient({
      url: `ws://127.0.0.1:${port}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 10, maxDelayMs: 50 },
    });
    cleanups.push(() => client.close());
    const seen: number[] = [];
    const resyncs: ResyncNeeded[] = [];
    const statuses: ConnectionStatus["state"][] = [];
    client.on("tick", (_data, { seq }) => seen.push(seq));
    client.onResync((resync) => resyncs.push(resync));
    client.onStatus(({ state }) => statuses.push(state));
    return { client, seen, resyncs, statuses };
  }

  it("delivers every event once and in order while sockets are killed mid-stream", async () => {
    const host = await startHost();
    cleanups.push(() => host.stop());
    const viewers = Array.from({ length: 5 }, () => connect(host.port));
    await Promise.all(viewers.map(({ client }) => client.join("stage")));

    const total = 600;
    for (let n = 1; n <= total; n++) {
      host.server.broadcast("stage", "tick", { n });
      // Kill right after a send, so frames are lost in flight.
      if (n % 100 === 50) host.kill();
      if (n % 10 === 0) await pause(5);
    }

    const all = Array.from({ length: total }, (_, i) => i + 1);
    for (const { seen, resyncs, statuses } of viewers) {
      await expect.poll(() => seen.length, { timeout: 5000 }).toBe(total);
      expect(seen).toEqual(all);
      expect(resyncs).toEqual([]);
      expect(statuses).toContain("reconnecting");
    }
  });

  it("asks for a resync after the server restarts and loses its rooms", async () => {
    const first = await startHost();
    const { client, seen, resyncs } = connect(first.port);
    await client.join("stage");
    for (let n = 1; n <= 3; n++) first.server.broadcast("stage", "tick", { n });
    await expect.poll(() => seen).toEqual([1, 2, 3]);

    await first.stop();
    const second = await startHost(first.port);
    cleanups.push(() => second.stop());
    await expect.poll(() => resyncs).toEqual([{ roomId: "stage", seq: 0 }]);
    second.server.broadcast("stage", "tick", { n: 1 });
    await expect.poll(() => seen).toEqual([1, 2, 3, 1]);
  });

  it("connects once a server that was down at startup comes up", async () => {
    const reserved = await startHost();
    await reserved.stop();
    const { client, statuses } = connect(reserved.port);
    const join = client.join("stage");
    await expect.poll(() => statuses).toContain("reconnecting");

    const host = await startHost(reserved.port);
    cleanups.push(() => host.stop());
    await expect(join).resolves.toEqual({ seq: 0 });
  });
});
