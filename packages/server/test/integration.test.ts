import { createLiveWireClient, type EventMeta, type LiveWireClient } from "@live-wire/client";
import { defineEvents, type EventData } from "@live-wire/core";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({
  vote: z.object({ optionId: z.string().min(1) }),
  results: z.object({ counts: z.record(z.string(), z.number()) }),
});
type Events = typeof events.schemas;

function nextEvent<K extends "vote" | "results">(
  client: LiveWireClient<Events>,
  type: K,
): Promise<{ data: EventData<Events, K>; meta: EventMeta }> {
  return new Promise((resolve) => {
    const off = client.on(type, (data, meta) => {
      off();
      resolve({ data, meta });
    });
  });
}

describe("server and client", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];

  async function connect(): Promise<LiveWireClient<Events>> {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket,
    });
    clients.push(client);
    await client.ready;
    return client;
  }

  beforeEach(async () => {
    server = await createLiveWireServer({ events, port: 0, host: "127.0.0.1", now: () => 1000 });
  });

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it("joins a room and fans out a client emit to every member, in seq order", async () => {
    const alice = await connect();
    const bob = await connect();

    expect(await alice.join("poll-1")).toEqual({ seq: 0 });
    await bob.join("poll-1");
    expect(server.roomSize("poll-1")).toBe(2);

    const bobGets = nextEvent(bob, "vote");
    const aliceGets = nextEvent(alice, "vote");
    alice.emit("poll-1", "vote", { optionId: "b" });

    const expected = { data: { optionId: "b" }, meta: { roomId: "poll-1", seq: 1, ts: 1000 } };
    expect(await bobGets).toEqual(expected);
    expect(await aliceGets).toEqual(expected);

    const second = nextEvent(bob, "vote");
    alice.emit("poll-1", "vote", { optionId: "a" });
    expect((await second).meta.seq).toBe(2);
    expect(bob.lastSeq("poll-1")).toBe(2);
  });

  it("does not deliver to clients in other rooms", async () => {
    const alice = await connect();
    const carol = await connect();
    await alice.join("poll-1");
    await carol.join("poll-2");

    const received: unknown[] = [];
    carol.on("vote", (data) => received.push(data));

    const aliceGets = nextEvent(alice, "vote");
    alice.emit("poll-1", "vote", { optionId: "a" });
    await aliceGets;
    // Round trip on carol's own socket so any stray frame would have arrived first.
    await carol.join("poll-2");
    expect(received).toEqual([]);
  });

  it("broadcasts server-side events with a typed payload", async () => {
    const alice = await connect();
    await alice.join("poll-1");
    const results = nextEvent(alice, "results");
    const seq = await server.broadcast("poll-1", "results", { counts: { a: 3, b: 5 } });
    expect(seq).toBe(1);
    expect((await results).data).toEqual({ counts: { a: 3, b: 5 } });
  });

  it("stops delivering after leave and when a socket closes", async () => {
    const alice = await connect();
    const bob = await connect();
    await alice.join("poll-1");
    await bob.join("poll-1");

    bob.close();
    await expect.poll(() => server.roomSize("poll-1")).toBe(1);

    alice.leave("poll-1");
    await expect.poll(() => server.roomSize("poll-1")).toBe(0);
  });

  it("rejects invalid payloads on both sides of the wire", async () => {
    const alice = await connect();
    await alice.join("poll-1");
    // Client-side validation fails fast.
    expect(() => alice.emit("poll-1", "vote", { optionId: "" })).toThrow(TypeError);

    // A raw socket that skips the client still gets a typed error from the server.
    const raw = new WebSocket(`ws://127.0.0.1:${server.port}`);
    await new Promise((resolve) => raw.once("open", resolve));
    const reply = new Promise<unknown>((resolve) =>
      raw.once("message", (data) => resolve(JSON.parse(data.toString()))),
    );
    raw.send(JSON.stringify({ v: 1, kind: "emit", roomId: "poll-1", type: "vote", data: {} }));
    expect(await reply).toMatchObject({
      kind: "error",
      code: "invalid_payload",
      roomId: "poll-1",
    });
    raw.close();
  });

  it("refuses emits to rooms the connection has not joined", async () => {
    const alice = await connect();
    const error = new Promise((resolve) => alice.onError(resolve));
    alice.emit("poll-9", "vote", { optionId: "a" });
    expect(await error).toMatchObject({ code: "not_in_room", roomId: "poll-9" });
  });
});
