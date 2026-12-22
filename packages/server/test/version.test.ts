import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { CLOSE_UNSUPPORTED_VERSION, defineEvents, NO_COMMON_VERSION } from "@live-wire/core";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket, WebSocketServer } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({ ping: z.object({ n: z.number() }) });
type Events = typeof events.schemas;

describe("version negotiation on connect", () => {
  let server: LiveWireServer<Events>;
  let client: LiveWireClient<Events> | undefined;

  beforeEach(async () => {
    server = await createLiveWireServer({ events, host: "127.0.0.1" });
  });
  afterEach(async () => {
    client?.close();
    client = undefined;
    await server.close();
  });

  it("settles on a shared version, even if the client prefers a newer one", async () => {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`, [
      "live-wire.v2",
      "live-wire.v1",
      NO_COMMON_VERSION,
    ]);
    await new Promise((resolve) => socket.once("open", resolve));
    expect(socket.protocol).toBe("live-wire.v1");
    socket.close();
  });

  it("closes a client with no version in common, with a code that says why", async () => {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`, [
      "live-wire.v2",
      NO_COMMON_VERSION,
    ]);
    const closed = await new Promise((resolve) =>
      socket.once("close", (code, reason) => resolve({ code, reason: reason.toString() })),
    );
    expect(closed).toEqual({ code: CLOSE_UNSUPPORTED_VERSION, reason: "supported versions: 1" });
    expect(server.metrics().connections).toBe(0);
  });

  it("accepts a client that does not negotiate, and checks the version per frame", async () => {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
    const frames: unknown[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    await new Promise((resolve) => socket.once("open", resolve));
    socket.send(JSON.stringify({ v: 2, kind: "join", roomId: "r" }));
    socket.send(JSON.stringify({ v: 1, kind: "join", roomId: "r" }));
    await expect
      .poll(() => frames)
      .toMatchObject([{ kind: "error", code: "unsupported_version" }, { kind: "joined" }]);
    socket.close();
  });

  it("tells the app and stops retrying when the server dropped the client's version", async () => {
    let connections = 0;
    const newer = new WebSocketServer({
      port: 0,
      host: "127.0.0.1",
      handleProtocols: () => NO_COMMON_VERSION,
    });
    newer.on("connection", (socket) => {
      connections += 1;
      socket.close(CLOSE_UNSUPPORTED_VERSION);
    });
    await new Promise((resolve) => newer.once("listening", resolve));
    const address = newer.address();
    if (typeof address !== "object" || !address) throw new Error("no port");

    client = createLiveWireClient({
      url: `ws://127.0.0.1:${address.port}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    const errors: string[] = [];
    client.onError((error) => errors.push(error.code));
    const states: string[] = [];
    client.onStatus((status) => states.push(status.state));

    await expect(client.join("r")).rejects.toThrow(/version/);
    await expect(client.ready).rejects.toThrow(/version/);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(errors).toEqual(["unsupported_version"]);
    expect(states).toEqual(["closed"]);
    expect(connections).toBe(1);
    await new Promise((resolve) => newer.close(resolve));
  });
});
