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
    server = await createLiveWireServer({ events, host: "127.0.0.1", maxPayloadBytes: 1024 });
  });
  afterEach(() => server.close());

  it("closes a connection that sends too large a frame, and only that one", async () => {
    const good = await openRaw();
    const bad = await openRaw();

    bad.socket.send(joinOfBytes("r", 1025));
    expect(await bad.closed).toBe(1009);

    good.socket.send(joinOfBytes("r", 1024));
    await expect.poll(() => good.frames).toMatchObject([{ kind: "joined", roomId: "r" }]);
    expect(server.roomSize("r")).toBe(1);
  });
});
