import { defineEvents } from "@live-wire/core";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { createLiveWireClient } from "../src/index.ts";
import { FakeSocket } from "./fake-socket.ts";

const events = defineEvents({ ping: z.object({ n: z.number() }) });

function setup() {
  const client = createLiveWireClient({ url: "ws://test", events, WebSocket: FakeSocket });
  const socket = FakeSocket.last as FakeSocket;
  socket.open();
  return { client, socket };
}

const event = (seq: number, n: number) => ({
  v: 1,
  kind: "event",
  roomId: "r",
  seq,
  ts: 0,
  type: "ping",
  data: { n },
});

describe("client", () => {
  it("drops duplicate and stale sequence numbers", async () => {
    const { client, socket } = setup();
    await client.ready;
    const seen: number[] = [];
    client.on("ping", (data) => seen.push(data.n));

    socket.receive(event(1, 10));
    socket.receive(event(2, 20));
    socket.receive(event(2, 20));
    socket.receive(event(1, 10));
    socket.receive(event(3, 30));

    expect(seen).toEqual([10, 20, 30]);
    expect(client.lastSeq("r")).toBe(3);
  });

  it("reports frames that fail validation instead of dispatching them", async () => {
    const { client, socket } = setup();
    await client.ready;
    const errors: string[] = [];
    client.onError((error) => errors.push(error.code));
    client.on("ping", () => errors.push("dispatched"));

    socket.receive({ ...event(1, 0), data: { n: "not a number" } });
    expect(errors).toEqual(["decode_failed"]);
  });

  it("steps over an event it cannot decode instead of asking for it again", async () => {
    const { client, socket } = setup();
    await client.ready;
    const seen: number[] = [];
    const errors: unknown[] = [];
    client.on("ping", (data) => seen.push(data.n));
    client.onError(({ code, reason, roomId }) => errors.push({ code, reason, roomId }));

    socket.receive(event(1, 10));
    socket.receive({ ...event(2, 20), type: "newer" });
    socket.receive({ ...event(2, 20), type: "newer" });
    socket.receive({ ...event(3, 30), data: {} });
    socket.receive(event(4, 40));

    expect(seen).toEqual([10, 40]);
    expect(errors).toEqual([
      { code: "decode_failed", reason: "unknown_event", roomId: "r" },
      { code: "decode_failed", reason: "invalid_payload", roomId: "r" },
    ]);
    expect(socket.sent).toEqual([]);
  });

  it("still notices a loss just before an event it cannot decode", async () => {
    const { client, socket } = setup();
    await client.ready;
    const errors: string[] = [];
    client.onError((error) => errors.push(error.code));

    socket.receive(event(1, 10));
    socket.receive({ ...event(3, 30), type: "newer" });

    expect(client.lastSeq("r")).toBe(1);
    expect(errors).toEqual([]);
    expect(socket.sent.map((frame) => JSON.parse(frame))).toMatchObject([
      { kind: "join", sinceSeq: 1 },
    ]);
  });

  it("refuses an invalid room id or position at once, without sending it", async () => {
    const { client, socket } = setup();
    await expect(client.join("no spaces")).rejects.toThrow(TypeError);
    await expect(client.join("r", { sinceSeq: -1 })).rejects.toThrow(/sinceSeq/);
    expect(() => client.emit("no spaces", "ping", { n: 1 })).toThrow(TypeError);
    expect(() => client.leave("")).toThrow(TypeError);
    expect(socket.sent).toEqual([]);
    expect(client.lastSeq("r")).toBe(0);
  });

  it("validates emits locally before sending", async () => {
    const { client, socket } = setup();
    await client.ready;
    const emitId = client.emit("r", "ping", { n: 1 });
    expect(JSON.parse(socket.sent[0] ?? "")).toEqual({
      v: 1,
      kind: "emit",
      roomId: "r",
      type: "ping",
      data: { n: 1 },
      emitId,
    });
    // @ts-expect-error n must be a number
    expect(() => client.emit("r", "ping", { n: "1" })).toThrow(TypeError);
  });
});

const sentFrames = (socket: FakeSocket): unknown[] => socket.sent.map((frame) => JSON.parse(frame));
const joined = (seq: number) => ({ v: 1, kind: "joined", roomId: "r", seq });

describe("client replay", () => {
  it("sends sinceSeq only for an explicit snapshot or a room it already tracks", async () => {
    const { client, socket } = setup();
    void client.join("r");
    await expect.poll(() => socket.sent.length).toBe(1);
    socket.receive(joined(4));
    socket.receive(event(5, 50));

    void client.join("r");
    void client.join("other", { sinceSeq: 7 });
    await expect.poll(() => socket.sent.length).toBe(3);

    expect(sentFrames(socket)).toEqual([
      { v: 1, kind: "join", roomId: "r" },
      { v: 1, kind: "join", roomId: "r", sinceSeq: 5 },
      { v: 1, kind: "join", roomId: "other", sinceSeq: 7 },
    ]);
  });

  it("sends the epoch its seq belongs to, and follows the room to a new one", async () => {
    const { client, socket } = setup();
    await client.ready;
    void client.join("r", { sinceSeq: 7, epoch: "old" });
    expect(client.epoch("r")).toBe("old");
    socket.receive({ ...joined(9), epoch: "new" });
    socket.receive({
      v: 1,
      kind: "error",
      code: "replay_unavailable",
      message: "gone",
      roomId: "r",
    });
    expect(client.epoch("r")).toBe("new");
    expect(client.lastSeq("r")).toBe(9);

    socket.receive(event(11, 11)); // a gap, so the client asks for a replay
    expect(sentFrames(socket)).toEqual([
      { v: 1, kind: "join", roomId: "r", sinceSeq: 7, epoch: "old" },
      { v: 1, kind: "join", roomId: "r", sinceSeq: 9, epoch: "new" },
    ]);

    socket.receive({ v: 1, kind: "left", roomId: "r" });
    expect(client.epoch("r")).toBeUndefined();
  });

  it("holds back events after a gap and rejoins once from the last seq seen", async () => {
    const { client, socket } = setup();
    await client.ready;
    const seen: number[] = [];
    client.on("ping", (data) => seen.push(data.n));
    socket.receive(joined(0));
    socket.receive(event(1, 1));

    socket.receive(event(3, 3));
    socket.receive(event(4, 4));
    expect(seen).toEqual([1]);
    expect(sentFrames(socket)).toEqual([{ v: 1, kind: "join", roomId: "r", sinceSeq: 1 }]);

    // The server answers with joined, then the replay; overlap with live is dropped.
    socket.receive(joined(4));
    for (const seq of [2, 3, 4]) socket.receive(event(seq, seq));
    socket.receive(event(4, 4));
    socket.receive(event(5, 5));
    expect(seen).toEqual([1, 2, 3, 4, 5]);
    expect(client.lastSeq("r")).toBe(5);
  });

  it("turns replay_unavailable into a resync and resumes after the joined seq", async () => {
    const { client, socket } = setup();
    await client.ready;
    const seen: number[] = [];
    const resyncs: unknown[] = [];
    const errors: unknown[] = [];
    client.on("ping", (data) => seen.push(data.n));
    client.onResync((resync) => resyncs.push(resync));
    client.onError((error) => errors.push(error));

    void client.join("r", { sinceSeq: 2 });
    await expect.poll(() => socket.sent.length).toBe(1);
    socket.receive(joined(10));
    socket.receive({
      v: 1,
      kind: "error",
      code: "replay_unavailable",
      message: "gone",
      roomId: "r",
    });
    socket.receive(event(11, 11));

    expect(resyncs).toEqual([{ roomId: "r", seq: 10 }]);
    expect(errors).toEqual([]);
    expect(seen).toEqual([11]);
    expect(socket.sent).toHaveLength(1);
  });
});

describe("events the server skipped on purpose", () => {
  const skipped = (fromSeq: number, toSeq: number) => ({
    v: 1,
    kind: "skipped",
    roomId: "r",
    fromSeq,
    toSeq,
  });

  async function setupRoom() {
    const { client, socket } = setup();
    await client.ready;
    const seen: number[] = [];
    client.on("ping", (data) => seen.push(data.n));
    socket.receive(joined(0));
    socket.receive(event(1, 1));
    return { client, socket, seen };
  }

  it("moves past a skipped range without asking for a replay", async () => {
    const { client, socket, seen } = await setupRoom();
    socket.receive(skipped(2, 4));
    expect(client.lastSeq("r")).toBe(4);
    socket.receive(event(5, 5));

    expect(seen).toEqual([1, 5]);
    expect(sentFrames(socket)).toEqual([]);
  });

  it("still replays when events before the skipped range were lost", async () => {
    const { client, socket, seen } = await setupRoom();
    socket.receive(skipped(3, 4)); // seq 2 never arrived and was not skipped
    socket.receive(event(5, 5));

    expect(client.lastSeq("r")).toBe(1);
    expect(seen).toEqual([1]);
    expect(sentFrames(socket)).toEqual([{ v: 1, kind: "join", roomId: "r", sinceSeq: 1 }]);
  });

  it("ignores a skipped range it is already past, or for a room it is not in", async () => {
    const { client, socket } = await setupRoom();
    socket.receive(event(2, 2));
    socket.receive(skipped(1, 1));
    socket.receive({ ...skipped(1, 3), roomId: "other" });

    expect(client.lastSeq("r")).toBe(2);
    expect(client.lastSeq("other")).toBe(0);
    expect(sentFrames(socket)).toEqual([]);
  });
});
