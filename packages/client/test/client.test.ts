import { defineEvents } from "@live-wire/core";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { createLiveWireClient, type WebSocketLike } from "../src/index.ts";

const events = defineEvents({ ping: z.object({ n: z.number() }) });

class FakeSocket implements WebSocketLike {
  static last: FakeSocket | undefined;
  readyState = 0;
  sent: string[] = [];
  readonly listeners = new Map<string, Array<(event: { data: unknown }) => void>>();

  constructor(readonly url: string) {
    FakeSocket.last = this;
  }
  addEventListener(type: string, listener: (event: { data: unknown }) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }
  emitLocal(type: string, data: unknown = undefined) {
    for (const listener of this.listeners.get(type) ?? []) listener({ data });
  }
  send(data: string) {
    this.sent.push(data);
  }
  close() {
    this.readyState = 3;
  }
  open() {
    this.readyState = 1;
    this.emitLocal("open");
  }
  receive(frame: unknown) {
    this.emitLocal("message", JSON.stringify(frame));
  }
}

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

  it("validates emits locally before sending", async () => {
    const { client, socket } = setup();
    await client.ready;
    client.emit("r", "ping", { n: 1 });
    expect(JSON.parse(socket.sent[0] ?? "")).toEqual({
      v: 1,
      kind: "emit",
      roomId: "r",
      type: "ping",
      data: { n: 1 },
    });
    // @ts-expect-error n must be a number
    expect(() => client.emit("r", "ping", { n: "1" })).toThrow(TypeError);
  });
});
