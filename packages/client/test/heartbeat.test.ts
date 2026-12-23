import { defineEvents } from "@live-wire/core";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import { createLiveWireClient, type LiveWireClientOptions } from "../src/index.ts";
import { FakeSocket } from "./fake-socket.ts";

const events = defineEvents({ note: z.number() });
const PING = { v: 1, kind: "ping" };
const PONG = { v: 1, kind: "pong" };
const note = (seq: number) => ({
  v: 1,
  kind: "event",
  roomId: "r",
  seq,
  ts: 0,
  type: "note",
  data: seq,
});

let sockets: FakeSocket[];

class TrackedSocket extends FakeSocket {
  constructor(url: string) {
    super(url);
    sockets.push(this);
  }
}

function setup(options: Partial<LiveWireClientOptions<typeof events.schemas>> = {}) {
  const client = createLiveWireClient({
    url: "ws://test",
    events,
    WebSocket: TrackedSocket,
    ...options,
  });
  const states: string[] = [];
  client.onStatus(({ state }) => states.push(state));
  const [socket] = sockets;
  if (!socket) throw new Error("The client opened no socket");
  const sent = () => socket.sent.map((frame): unknown => JSON.parse(frame));
  return { client, socket, states, sent };
}

describe("client heartbeat", () => {
  beforeEach(() => {
    sockets = [];
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(1);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("asks after 15 silent seconds, and is content with any answer", () => {
    const { socket, states, sent } = setup();
    socket.open();
    vi.advanceTimersByTime(14_999);
    expect(sent()).toEqual([]);
    vi.advanceTimersByTime(1);
    expect(sent()).toEqual([PING]);

    vi.advanceTimersByTime(14_999);
    socket.receive(PONG);
    vi.advanceTimersByTime(15_000);
    expect(sent()).toEqual([PING, PING]);
    socket.receive(note(1));
    vi.advanceTimersByTime(14_999);
    expect(states).toEqual(["open"]);
  });

  it("sends nothing while events keep coming", () => {
    const { socket, sent } = setup();
    socket.open();
    for (let seq = 1; seq <= 10; seq++) {
      vi.advanceTimersByTime(10_000);
      socket.receive(note(seq));
    }
    expect(sent()).toEqual([]);
  });

  it("gives up on a silent connection without waiting for it to close", () => {
    const { client, socket, states } = setup();
    const seen: number[] = [];
    client.on("note", (n) => seen.push(n));
    socket.open();
    vi.advanceTimersByTime(30_000);
    expect(states).toEqual(["open", "reconnecting"]);
    expect(socket.readyState).toBe(3);

    // The old socket's own close event and late frames come after it was given up.
    socket.receive(note(1));
    socket.drop();
    expect(seen).toEqual([]);
    expect(states).toEqual(["open", "reconnecting"]);
    vi.advanceTimersByTime(1000);
    expect(sockets).toHaveLength(2);
    sockets[1]?.open();
    expect(client.status).toEqual({ state: "open" });
  });

  it("closes for good on silence when reconnect is off", () => {
    const { states } = setup({ reconnect: false, heartbeatMs: 100 });
    sockets[0]?.open();
    vi.advanceTimersByTime(200);
    expect(states).toEqual(["open", "closed"]);
  });

  it("stops asking once the connection is lost or closed", () => {
    const { client, socket, sent } = setup();
    socket.open();
    socket.drop();
    vi.advanceTimersByTime(60_000);
    expect(sent()).toEqual([]);
    client.close();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("refuses a heartbeat that would never or always fire", () => {
    for (const heartbeatMs of [0, -1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 31]) {
      expect(() => setup({ heartbeatMs })).toThrow(RangeError);
    }
    expect(sockets).toEqual([]);
  });
});
