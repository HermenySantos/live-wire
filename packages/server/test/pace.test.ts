import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

const events = defineEvents({ note: z.object({ n: z.number() }) });
type Events = typeof events.schemas;

interface Frame {
  readonly kind: string;
  readonly code?: string;
}

describe("limits on joins and invalid frames, over real sockets", () => {
  let server: LiveWireServer<Events>;
  const sockets: WebSocket[] = [];

  async function start(options: Partial<LiveWireServerOptions<Events>>) {
    server = await createLiveWireServer({ events, host: "127.0.0.1", ...options });
  }

  async function open() {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
    sockets.push(socket);
    const frames: Frame[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    await new Promise((resolve) => socket.once("open", resolve));
    const send = (message: object) => socket.send(JSON.stringify({ v: 1, ...message }));
    const join = (roomId: string) => send({ kind: "join", roomId });
    return { socket, frames, send, join };
  }

  afterEach(async () => {
    for (const socket of sockets.splice(0)) socket.terminate();
    await server.close();
  });

  it("slows down a connection that joins again and again, and only that one", async () => {
    const asked: string[] = [];
    await start({
      maxJoinsPerSecond: 5,
      maxRoomsPerConnection: 2,
      onJoin: ({ roomId }) => {
        asked.push(roomId);
        return true;
      },
    });
    const flooder = await open();
    const other = await open();
    const startedAt = performance.now();
    for (let i = 0; i < 8; i++) flooder.join("flooded");
    other.join("quiet");

    // The hook and the replay are what a join costs, so those have to wait too.
    await expect.poll(() => other.frames.length).toBe(1);
    expect(asked.filter((roomId) => roomId === "flooded")).toHaveLength(5);

    await expect.poll(() => flooder.frames.length, { timeout: 3000 }).toBe(8);
    // Three more than the five it may do at once, at five per second.
    expect(performance.now() - startedAt).toBeGreaterThan(550);
    expect(flooder.frames.every(({ kind }) => kind === "joined")).toBe(true);
    expect(server.metrics().throttled).toBe(3);
  });

  it("lets a client return to all of its rooms at once", async () => {
    await start({ maxJoinsPerSecond: 1, maxRoomsPerConnection: 40 });
    const { frames, join } = await open();
    for (let i = 0; i < 40; i++) join(`room-${i}`);
    await expect.poll(() => frames.length).toBe(40);
    expect(server.metrics().throttled).toBe(0);
  });

  it("keeps the order of what waits behind a join", async () => {
    await start({ maxJoinsPerSecond: 5, maxRoomsPerConnection: 1 });
    const { frames, send, join } = await open();
    for (let i = 0; i < 6; i++) join("r");
    send({ kind: "emit", roomId: "r", type: "note", data: { n: 1 } });
    send({ kind: "leave", roomId: "r" });
    await expect.poll(() => frames.length).toBe(8);
    expect(frames.slice(5).map(({ kind }) => kind)).toEqual(["joined", "event", "left"]);
  });

  it("slows down a connection that sends invalid frames of any kind", async () => {
    await start({ maxInvalidFramesPerSecond: 4 });
    const { socket, frames, send, join } = await open();
    const startedAt = performance.now();
    socket.send("{");
    socket.send(Buffer.from([1]));
    send({ kind: "nonsense" });
    send({ kind: "emit", roomId: "r", type: "unknown", data: {} });
    send({ kind: "emit", roomId: "r", type: "note", data: {} });
    join("r");
    await expect.poll(() => frames.length).toBe(6);
    expect(performance.now() - startedAt).toBeGreaterThan(200);
    expect(frames.map(({ kind, code }) => code ?? kind)).toEqual([
      "invalid_json",
      "invalid_envelope",
      "invalid_envelope",
      "unknown_event",
      "invalid_payload",
      "joined",
    ]);
    expect(server.metrics().throttled).toBe(1);
  });

  it("forgets a flooder that hangs up, and what it had waiting", async () => {
    let asked = 0;
    await start({
      maxJoinsPerSecond: 1,
      maxRoomsPerConnection: 1,
      onJoin: () => {
        asked += 1;
        return true;
      },
    });
    const { socket, frames, join } = await open();
    // At one per second, what the server has already read would take minutes.
    for (let i = 0; i < 300; i++) join("r");
    await expect.poll(() => frames.length).toBe(1);
    expect(server.roomSize("r")).toBe(1);
    socket.terminate();
    await expect.poll(() => server.roomSize("r"), { timeout: 3000 }).toBe(0);
    // The first, and the few that came due before the server noticed. Running the rest would let
    // a flooder skip the limit by connecting again and again.
    expect(asked).toBeLessThan(5);
  });

  it("closes while a join is waiting", async () => {
    await start({ maxJoinsPerSecond: 1, maxRoomsPerConnection: 1 });
    const { frames, join } = await open();
    for (let i = 0; i < 5; i++) join("r");
    await expect.poll(() => frames.length).toBe(1);
    // afterEach closes the server.
  });
});
