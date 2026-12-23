import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({ note: z.object({ from: z.number(), n: z.number() }) });
type Events = typeof events.schemas;
interface Note {
  readonly from: number;
  readonly n: number;
  readonly seq: number;
}

const EMITTERS = 20;
const NOTES = 100;
const ROOMS = ["red", "blue"];

/** 0 to 2 ms, different per event but the same on every run. */
const jitterMs = ({ from, n }: { from: number; n: number }) => (from * 7 + n * 13) % 3;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// The guarantees listed in ADR 0001, "Ordering guarantees".
describe("ordering with concurrent emitters", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];

  function connect() {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket,
    });
    clients.push(client);
    const heard = new Map<string, Note[]>(ROOMS.map((room) => [room, []]));
    client.on("note", (data, { roomId, seq }) => heard.get(roomId)?.push({ ...data, seq }));
    return { client, heard };
  }

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it.each([
    { hook: "no hook", onEmit: undefined, refused: 0 },
    {
      hook: "an async hook that takes a different time per event and refuses some",
      onEmit: async ({ data }: { data: { from: number; n: number } }) => {
        await sleep(jitterMs(data));
        return data.n % 10 !== 0;
      },
      refused: NOTES / 10,
    },
  ])("holds with $hook", async ({ onEmit, refused }) => {
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      maxEmitsPerSecond: NOTES * ROOMS.length,
      ...(onEmit ? { onEmit } : {}),
    });
    const members = Array.from({ length: EMITTERS }, connect);
    await Promise.all(members.flatMap(({ client }) => ROOMS.map((room) => client.join(room))));

    // Everyone emits to both rooms, giving the others a turn between emits.
    await Promise.all(
      members.map(async ({ client }, from) => {
        for (let n = 0; n < NOTES; n++) {
          for (const room of ROOMS) client.emit(room, "note", { from, n });
          await sleep(0);
        }
      }),
    );

    const expected = EMITTERS * (NOTES - refused);
    const counts = () => members.flatMap(({ heard }) => [...heard.values()].map((h) => h.length));
    await expect.poll(() => Math.min(...counts()), { timeout: 10_000 }).toBe(expected);

    for (const room of ROOMS) {
      const reference = members[0]?.heard.get(room) ?? [];
      // 1. Every member hears the same events in the same order, with no holes in seq.
      expect(reference.map(({ seq }) => seq)).toEqual(
        Array.from({ length: expected }, (_, i) => i + 1),
      );
      for (const { heard } of members) expect(heard.get(room)).toEqual(reference);
      // 2. Each emitter's own events keep the order it sent them in.
      for (let from = 0; from < EMITTERS; from++) {
        const own = reference.filter((note) => note.from === from).map(({ n }) => n);
        expect(own).toEqual([...own].sort((a, b) => a - b));
      }
      // The emitters really did overlap: this is not one client after the other.
      const switches = reference.filter((note, i) => note.from !== reference[i - 1]?.from);
      expect(switches.length).toBeGreaterThan(EMITTERS);
    }
  });

  it("orders emits by acceptance, so a quick check overtakes a slow one", async () => {
    let release: (allowed: boolean) => void = () => {};
    const slow = new Promise<boolean>((resolve) => {
      release = resolve;
    });
    let slowAsked = false;
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      onEmit: ({ data }) => {
        if (data.from !== 0) return true;
        slowAsked = true;
        return slow;
      },
    });
    const first = connect();
    const second = connect();
    await Promise.all([first.client.join("red"), second.client.join("red")]);

    first.client.emit("red", "note", { from: 0, n: 0 });
    await expect.poll(() => slowAsked).toBe(true);
    // Another connection and the server itself do not wait for it.
    second.client.emit("red", "note", { from: 1, n: 0 });
    await expect.poll(() => second.heard.get("red")).toHaveLength(1);
    server.broadcast("red", "note", { from: 2, n: 0 });
    release(true);

    await expect.poll(() => first.heard.get("red")).toHaveLength(3);
    expect(first.heard.get("red")?.map(({ from }) => from)).toEqual([1, 2, 0]);
  });

  it("handles an emit sent right behind its join, however long onJoin takes", async () => {
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      onJoin: () => sleep(20).then(() => true),
    });
    const { client, heard } = connect();
    await client.ready;
    const joined = client.join("red");
    client.emit("red", "note", { from: 0, n: 0 });
    await joined;
    await expect.poll(() => heard.get("red")).toEqual([{ from: 0, n: 0, seq: 1 }]);
  });
});
