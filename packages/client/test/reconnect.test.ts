import { defineEvents } from "@live-wire/core";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import {
  type ConnectionStatus,
  createLiveWireClient,
  type ReconnectOptions,
} from "../src/index.ts";
import { FakeSocket } from "./fake-socket.ts";

const events = defineEvents({ ping: z.object({ n: z.number() }) });

const joined = (roomId: string, seq: number) => ({ v: 1, kind: "joined", roomId, seq });
const event = (roomId: string, seq: number) => ({
  v: 1,
  kind: "event",
  roomId,
  seq,
  ts: 0,
  type: "ping",
  data: { n: seq },
});
const sent = (socket: FakeSocket): unknown[] => socket.sent.map((frame) => JSON.parse(frame));

/** Every socket the client under test has opened, oldest first. */
let sockets: FakeSocket[];

class TrackedSocket extends FakeSocket {
  constructor(url: string) {
    super(url);
    sockets.push(this);
  }
}

function socketAt(index: number): FakeSocket {
  const socket = sockets[index];
  if (!socket) throw new Error(`The client has not opened socket ${index}`);
  return socket;
}

function setup(reconnect?: ReconnectOptions | false) {
  const client = createLiveWireClient({
    url: "ws://test",
    events,
    WebSocket: TrackedSocket,
    ...(reconnect === undefined ? {} : { reconnect }),
  });
  const statuses: ConnectionStatus[] = [];
  client.onStatus((status) => statuses.push(status));
  return { client, statuses };
}

describe("client reconnect", () => {
  beforeEach(() => {
    sockets = [];
    vi.useFakeTimers();
    // The top of the jitter window, so each delay is known.
    vi.spyOn(Math, "random").mockReturnValue(1);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("reports each connection state, with the attempt and delay while reconnecting", () => {
    const { client, statuses } = setup();
    expect(client.status).toEqual({ state: "connecting" });
    socketAt(0).open();
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).drop();
    vi.advanceTimersByTime(2000);
    socketAt(2).open();
    client.close();

    expect(statuses).toEqual([
      { state: "open" },
      { state: "reconnecting", attempt: 1, delayMs: 1000 },
      { state: "reconnecting", attempt: 2, delayMs: 2000 },
      { state: "open" },
      { state: "closed" },
    ]);
    expect(client.status).toEqual({ state: "closed" });
  });

  it("waits out the delay before opening another socket", () => {
    setup();
    socketAt(0).open();
    socketAt(0).drop();
    vi.advanceTimersByTime(999);
    expect(sockets).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(sockets).toHaveLength(2);
  });

  it("keeps backing off when connections open and drop straight away", () => {
    const { statuses } = setup({ baseDelayMs: 10, maxDelayMs: 40 });
    const delays = () =>
      statuses.flatMap((status) => (status.state === "reconnecting" ? [status.delayMs] : []));
    for (let i = 0; i < 4; i++) {
      socketAt(i).open();
      socketAt(i).drop();
      vi.advanceTimersByTime(40);
    }
    expect(delays()).toEqual([10, 20, 40, 40]);

    // A connection that outlasts the longest delay is stable, so the next drop starts over.
    socketAt(4).open();
    vi.advanceTimersByTime(40);
    socketAt(4).drop();
    expect(delays().at(-1)).toBe(10);
  });

  it("rejoins every room from its last seq before anything else is sent", () => {
    const { client } = setup();
    client.onStatus((status) => {
      if (status.state === "open" && sockets.length === 2) client.emit("a", "ping", { n: 1 });
    });
    socketAt(0).open();
    void client.join("a");
    void client.join("b");
    void client.join("gone");
    for (const roomId of ["a", "b", "gone"]) socketAt(0).receive(joined(roomId, 0));
    socketAt(0).receive(event("a", 1));
    socketAt(0).receive(event("a", 2));
    client.leave("gone");
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).open();

    expect(sent(socketAt(1))).toEqual([
      { v: 1, kind: "join", roomId: "a", sinceSeq: 2 },
      { v: 1, kind: "join", roomId: "b", sinceSeq: 0 },
      { v: 1, kind: "emit", roomId: "a", type: "ping", data: { n: 1 }, emitId: "1" },
    ]);
    expect(client.lastSeq("gone")).toBe(0);
  });

  it("can still replay a gap after a drop interrupted an earlier gap replay", () => {
    const { client } = setup();
    socketAt(0).open();
    void client.join("a");
    socketAt(0).receive(joined("a", 0));
    socketAt(0).receive(event("a", 2)); // gap: a rejoin is in flight when the socket drops
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    socketAt(1).receive(event("a", 3));

    expect(sent(socketAt(1))).toHaveLength(2);
  });

  it("holds a join made while offline and resolves it after the reconnect", async () => {
    const { client } = setup();
    socketAt(0).open();
    socketAt(0).drop();
    const join = client.join("a", { sinceSeq: 7 });
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    expect(sent(socketAt(1))).toEqual([{ v: 1, kind: "join", roomId: "a", sinceSeq: 7 }]);
    socketAt(1).receive(joined("a", 9));
    await expect(join).resolves.toEqual({ seq: 9 });
  });

  it("does not rejoin a room left while offline, and rejects its waiting join", async () => {
    const { client } = setup();
    const join = client.join("a");
    client.leave("a");
    socketAt(0).open();
    expect(sent(socketAt(0))).toEqual([]);
    await expect(join).rejects.toThrow(/left/i);
  });

  it("rejects a join when the room is left and the socket drops before the answer", async () => {
    const { client } = setup();
    socketAt(0).open();
    const join = client.join("a");
    client.leave("a");
    socketAt(0).drop();
    await expect(join).rejects.toThrow(/left/i);
  });

  it("rejects a refused join and does not ask for the room again", async () => {
    const { client } = setup();
    socketAt(0).open();
    const join = client.join("a");
    socketAt(0).receive({
      v: 1,
      kind: "error",
      code: "too_many_rooms",
      message: "full",
      roomId: "a",
    });
    await expect(join).rejects.toThrow("full");
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    expect(sent(socketAt(1))).toEqual([]);
  });

  it("leaves a room it is no longer allowed in, but not over a refused emit", async () => {
    const { client } = setup();
    const errors: string[] = [];
    client.onError(({ code }) => errors.push(code));
    socketAt(0).open();
    const join = client.join("a");
    socketAt(0).receive({ v: 1, kind: "joined", roomId: "a", seq: 0 });
    await join;
    const refuse = (code: string) =>
      socketAt(0).receive({ v: 1, kind: "error", code, message: "no", roomId: "a" });

    refuse("emit_forbidden");
    expect(client.lastSeq("a")).toBe(0);
    socketAt(0).receive({
      v: 1,
      kind: "event",
      roomId: "a",
      seq: 1,
      ts: 0,
      type: "ping",
      data: { n: 1 },
    });
    expect(client.lastSeq("a")).toBe(1);

    refuse("join_forbidden");
    expect(client.lastSeq("a")).toBe(0);
    expect(errors).toEqual(["emit_forbidden", "join_forbidden"]);
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    expect(sent(socketAt(1))).toEqual([]);
  });

  it("throws on emit while offline instead of queueing", () => {
    const { client } = setup();
    socketAt(0).open();
    socketAt(0).drop();
    expect(() => client.emit("a", "ping", { n: 1 })).toThrow(/not connected/);
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    expect(sent(socketAt(1))).toEqual([]);
  });

  it("keeps ready pending through failed first attempts", async () => {
    const { client } = setup();
    socketAt(0).drop();
    vi.advanceTimersByTime(1000);
    socketAt(1).open();
    await expect(client.ready).resolves.toBeUndefined();
  });

  it("stops for good on close: no retry, and waiting promises reject", async () => {
    const { client, statuses } = setup();
    const join = client.join("a");
    socketAt(0).drop();
    client.close();
    client.close();
    vi.advanceTimersByTime(60_000);

    expect(sockets).toHaveLength(1);
    expect(statuses.filter((status) => status.state === "closed")).toHaveLength(1);
    await expect(client.ready).rejects.toThrow(/closed/);
    await expect(join).rejects.toThrow(/closed/);
    await expect(client.join("b")).rejects.toThrow(/closed/);
  });

  it("never tells a later handler about a status that an earlier one ended", () => {
    const { client } = setup();
    const states: string[] = [];
    client.onStatus(({ state }) => {
      if (state === "reconnecting") client.close();
    });
    client.onStatus(({ state }) => states.push(state));
    socketAt(0).open();
    socketAt(0).drop();
    vi.advanceTimersByTime(60_000);
    expect(states).toEqual(["open", "closed"]);
    expect(sockets).toHaveLength(1);
  });

  it("ignores frames that arrive after close", () => {
    const { client } = setup();
    const seen: number[] = [];
    client.on("ping", (_data, { seq }) => seen.push(seq));
    socketAt(0).open();
    client.close();
    socketAt(0).receive(event("a", 1));
    expect(seen).toEqual([]);
  });

  it("goes straight to closed when reconnect is off", async () => {
    const { client, statuses } = setup(false);
    socketAt(0).drop();
    vi.advanceTimersByTime(60_000);
    expect(sockets).toHaveLength(1);
    expect(statuses).toEqual([{ state: "closed" }]);
    await expect(client.ready).rejects.toThrow(/ws:\/\/test/);
  });
});
