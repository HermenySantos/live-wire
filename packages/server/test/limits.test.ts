import { createLiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({ note: z.unknown() });

const join = (roomId: string) => JSON.stringify({ v: 1, kind: "join", roomId });

/** A join frame padded to an exact size. The decoder strips the unknown `pad` field. */
function joinOfBytes(roomId: string, bytes: number): string {
  const frame = (pad: string) => JSON.stringify({ v: 1, kind: "join", roomId, pad });
  return frame("x".repeat(bytes - frame("").length));
}

describe("limits, over real sockets", () => {
  let server: LiveWireServer<typeof events.schemas>;

  async function openRaw() {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
    const frames: unknown[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    const closed = new Promise<number>((resolve) => socket.once("close", resolve));
    await new Promise((resolve) => socket.once("open", resolve));
    return { socket, frames, closed };
  }

  beforeEach(async () => {
    server = await createLiveWireServer({ events, host: "127.0.0.1" });
  });
  afterEach(() => server.close());

  it("closes a connection that sends too large a frame, and only that one", async () => {
    const good = await openRaw();
    const bad = await openRaw();

    bad.socket.send(joinOfBytes("r", 64 * 1024 + 1));
    expect(await bad.closed).toBe(1009);

    good.socket.send(joinOfBytes("r", 64 * 1024));
    await expect.poll(() => good.frames).toMatchObject([{ kind: "joined", roomId: "r" }]);
    expect(server.roomSize("r")).toBe(1);
  });

  it("holds a connection to its room limit, counting only the rooms it is in", async () => {
    const small = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      maxRoomsPerConnection: 2,
    });
    const client = createLiveWireClient({ url: `ws://127.0.0.1:${small.port}`, events, WebSocket });
    await client.join("a");
    await client.join("b");
    await expect(client.join("c")).rejects.toThrow(/at most 2 rooms/);
    await client.join("a"); // Already in it, so it takes no extra place.
    client.leave("a");
    await client.join("c");
    client.close();
    await small.close();
  });

  it.each([
    "maxPayloadBytes",
    "maxRoomsPerConnection",
    "maxEmitsPerSecond",
    "maxJoinsPerSecond",
    "maxInvalidFramesPerSecond",
    "highWaterMarkBytes",
  ])("refuses a %s that would switch the limit off", async (name) => {
    for (const value of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(createLiveWireServer({ events, [name]: value })).rejects.toThrow(RangeError);
    }
  });

  it("tells the app its emit was too large, then reconnects", async () => {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    const errors: string[] = [];
    client.onError((error) => errors.push(error.code));
    const notes: unknown[] = [];
    client.on("note", (data) => notes.push(data));
    await client.join("r");

    client.emit("r", "note", "x".repeat(64 * 1024));
    await expect.poll(() => errors).toEqual(["frame_too_large"]);
    await expect.poll(() => client.status.state).toBe("open");
    client.emit("r", "note", "small");
    await expect.poll(() => notes).toEqual(["small"]);
    expect(errors).toEqual(["frame_too_large"]);
    client.close();
  });

  it("refuses a payload nested too deeply instead of crashing on it", async () => {
    const { socket, frames } = await openRaw();
    socket.send(join("r"));
    const deep = "[".repeat(30_000) + "]".repeat(30_000);
    socket.send(`{"v":1,"kind":"emit","roomId":"r","type":"note","data":${deep}}`);
    socket.send(join("r"));

    // The refused event has not used up a seq.
    await expect
      .poll(() => frames)
      .toMatchObject([
        { kind: "joined", seq: 0 },
        { kind: "error", code: "invalid_payload" },
        { kind: "joined", seq: 0 },
      ]);
  });
});
