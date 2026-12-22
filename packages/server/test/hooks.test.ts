import { Socket } from "node:net";
import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

const events = defineEvents({
  chat: z.object({ text: z.string().trim() }),
  score: z.object({ points: z.number() }),
});
type Events = typeof events.schemas;

/** A promise the test settles by hand, to hold a hook open. */
function gate<T>() {
  let open: (value: T) => void = () => {};
  const promise = new Promise<T>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

describe("authorization hooks", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];
  const sockets: WebSocket[] = [];

  async function start(options: Partial<LiveWireServerOptions<Events>>) {
    server = await createLiveWireServer({ events, host: "127.0.0.1", ...options });
  }

  function connect(user = "ann") {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}/?user=${user}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    clients.push(client);
    const errors: unknown[] = [];
    client.onError(({ code, roomId }) => errors.push({ code, roomId }));
    const chats: string[] = [];
    client.on("chat", ({ text }, { seq }) => chats.push(`${seq}:${text}`));
    return { client, errors, chats };
  }

  async function openRaw() {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
    sockets.push(socket);
    const frames: unknown[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    await new Promise((resolve) => socket.once("open", resolve));
    const send = (message: object) => socket.send(JSON.stringify({ v: 1, ...message }));
    return { socket, frames, send };
  }

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    for (const socket of sockets.splice(0)) socket.terminate();
    await server.close();
  });

  it("lets onJoin decide by room and by the request that opened the connection", async () => {
    await start({
      onJoin: async ({ request, roomId }) =>
        roomId === "lobby" || request.url?.endsWith("user=vip") === true,
    });
    const ann = connect("ann");
    const vip = connect("vip");
    await vip.client.join("backstage");
    await ann.client.join("lobby");
    await expect(ann.client.join("backstage")).rejects.toThrow(/Not allowed to join/);

    expect(ann.errors).toEqual([{ code: "join_forbidden", roomId: "backstage" }]);
    expect(server.roomSize("backstage")).toBe(1);
    expect(server.roomSize("lobby")).toBe(1);
  });

  it("lets onEmit refuse an event, which uses no seq and stays in the room", async () => {
    const seen: unknown[] = [];
    await start({
      onEmit: ({ roomId, type, data }) => {
        seen.push({ roomId, type, data });
        return type === "chat" && data.text !== "spam";
      },
    });
    const { client, errors, chats } = connect();
    await client.join("r");
    client.emit("r", "score", { points: 99 });
    client.emit("r", "chat", { text: "spam" });
    client.emit("r", "chat", { text: " hi " });

    await expect.poll(() => chats).toEqual(["1:hi"]);
    const refused = { code: "emit_forbidden", roomId: "r" };
    expect(errors).toEqual([refused, refused]);
    // The hook sees the payload as the room gets it, after the schema has trimmed it.
    expect(seen.at(-1)).toEqual({ roomId: "r", type: "chat", data: { text: "hi" } });
  });

  it("does not ask onEmit about invalid emits, other rooms or server broadcasts", async () => {
    let asked = 0;
    await start({
      onEmit: () => {
        asked += 1;
        return false;
      },
    });
    const { frames, send } = await openRaw();
    send({ kind: "emit", roomId: "r", type: "chat", data: { text: "hi" } });
    send({ kind: "join", roomId: "r" });
    send({ kind: "emit", roomId: "r", type: "chat", data: {} });
    await expect.poll(() => frames.length).toBe(3);
    expect(await server.broadcast("r", "chat", { text: "from the server" })).toBe(1);
    await expect.poll(() => frames.length).toBe(4);
    expect(asked).toBe(0);
  });

  it("refuses when a hook throws, rejects or answers something other than true", async () => {
    const failures: unknown[] = [];
    const down = new Error("database down");
    await start({
      onJoin: ({ roomId }) => {
        if (roomId === "throws") throw down;
        if (roomId === "rejects") return Promise.reject(down);
        // What a JavaScript caller could return by mistake.
        if (roomId === "truthy") return JSON.parse('"no"');
        return true;
      },
      onHookError: (error) => failures.push(error),
    });
    const { client } = connect();
    for (const roomId of ["throws", "rejects", "truthy"]) {
      await expect(client.join(roomId)).rejects.toThrow(/Not allowed to join/);
      expect(server.roomSize(roomId)).toBe(0);
    }
    expect(failures).toEqual([down, down]);
    await client.join("fine");
  });

  it("asks again on a reconnect, so access can be taken away", async () => {
    let allowed = true;
    await start({ onJoin: () => allowed });
    const { client, errors, chats } = connect();
    await client.join("r");
    allowed = false;
    // The server drops a connection that sends too large a frame, and the client comes back.
    client.emit("r", "chat", { text: "x".repeat(64 * 1024) });
    await expect
      .poll(() => errors)
      .toEqual([
        { code: "frame_too_large", roomId: undefined },
        { code: "join_forbidden", roomId: "r" },
      ]);
    expect(server.roomSize("r")).toBe(0);
    expect(chats).toEqual([]);
  });

  it("takes a member out of the room when its rejoin is refused", async () => {
    let allowed = true;
    await start({ onJoin: () => allowed });
    const { frames, send } = await openRaw();
    send({ kind: "join", roomId: "r" });
    await expect.poll(() => frames.length).toBe(1);
    allowed = false;
    send({ kind: "join", roomId: "r", sinceSeq: 0 });
    await expect.poll(() => frames.length).toBe(2);
    expect(frames[1]).toMatchObject({ code: "join_forbidden", roomId: "r" });
    expect(server.roomSize("r")).toBe(0);
  });

  it.each([
    { how: "is cut" },
    // `ws` reads on after a close frame, so here the server sees the close before the verdict.
    { how: "closes" },
  ])("does not leave a ghost member when the socket $how during onJoin", async ({ how }) => {
    const verdict = gate<boolean>();
    let asked = false;
    await start({
      onJoin: () => {
        asked = true;
        return verdict.promise;
      },
    });
    const { socket, send } = await openRaw();
    // Written together, so that both frames reach the server in one read.
    const stream = z.object({ _socket: z.instanceof(Socket) }).parse(socket)._socket;
    stream.cork();
    send({ kind: "join", roomId: "r" });
    if (how === "closes") socket.close();
    stream.uncork();
    await expect.poll(() => asked).toBe(true);
    if (how === "is cut") socket.terminate();
    await new Promise((resolve) => setTimeout(resolve, 50));
    verdict.open(true);
    await expect.poll(() => server.metrics().connections).toBe(0);
    // Long enough for the join to go through, and for the close waiting behind it.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(server.roomSize("r")).toBe(0);
  });

  it("still delivers an emit whose sender left while onEmit was thinking", async () => {
    const verdict = gate<boolean>();
    let asked = false;
    await start({
      onEmit: () => {
        asked = true;
        return verdict.promise;
      },
    });
    const watcher = connect();
    await watcher.client.join("r");
    const sender = connect();
    await sender.client.join("r");
    sender.client.emit("r", "chat", { text: "bye" });
    sender.client.close();
    await expect.poll(() => asked).toBe(true);
    verdict.open(true);
    await expect.poll(() => watcher.chats).toEqual(["1:bye"]);
    await expect.poll(() => server.roomSize("r")).toBe(1);
  });

  it("stops reading from a client that floods while a hook is slow", async () => {
    const verdict = gate<boolean>();
    await start({ onJoin: () => verdict.promise });
    const { socket, frames, send } = await openRaw();
    const text = "x".repeat(32 * 1024);
    send({ kind: "join", roomId: "r" });
    const count = 2000; // 64 MB, far more than the kernel buffers for a socket.
    for (let i = 0; i < count; i++) send({ kind: "leave", roomId: "r", text });

    await new Promise((resolve) => setTimeout(resolve, 200));
    // Most of it is still on the sender's side, not in the server's queue.
    expect(socket.bufferedAmount).toBeGreaterThan((count * text.length) / 2);

    verdict.open(true);
    await expect.poll(() => frames.length, { timeout: 10_000 }).toBe(count + 1);
  });

  it("closes while a hook is still pending", async () => {
    let asked = false;
    await start({
      onJoin: () => {
        asked = true;
        return new Promise<boolean>(() => {});
      },
    });
    const { send } = await openRaw();
    send({ kind: "join", roomId: "r" });
    await expect.poll(() => asked).toBe(true);
    // afterEach closes the server, and times out if the paused socket holds it open.
  });
});
