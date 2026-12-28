import { createLiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServerOptions } from "../src/index.ts";

const events = defineEvents(
  { note: z.object({ n: z.number() }), question: z.object({ n: z.number() }) },
  { question: { moderated: true } },
);

describe("maxEmitsPerSecond, over real sockets", () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function start(options: Partial<LiveWireServerOptions<typeof events.schemas>> = {}) {
    const server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      onJoin: () => true,
      ...options,
    });
    cleanups.push(() => server.close());
    return async (user = "") => {
      const client = createLiveWireClient({
        url: `ws://127.0.0.1:${server.port}/${user}`,
        events,
        WebSocket,
      });
      cleanups.push(() => client.close());
      const errors: Array<{ code: string; roomId?: string }> = [];
      const notes: number[] = [];
      client.onError(({ code, roomId }) =>
        errors.push({ code, ...(roomId === undefined ? {} : { roomId }) }),
      );
      client.on("note", ({ n }) => notes.push(n));
      await client.join("r");
      return { client, errors, notes };
    };
  }

  it("refuses what is over the limit, leaves no hole in seq, and spares everyone else", async () => {
    const connect = await start({ maxEmitsPerSecond: 3 });
    const flooder = await connect();
    const other = await connect();
    // In one go, so a slow machine cannot let the allowance grow back in between.
    for (let n = 1; n <= 5; n++) flooder.client.emit("r", "note", { n });
    await expect
      .poll(() => flooder.errors)
      .toEqual([
        { code: "rate_limited", roomId: "r" },
        { code: "rate_limited", roomId: "r" },
      ]);

    other.client.emit("r", "note", { n: 100 });
    await expect.poll(() => other.notes).toEqual([1, 2, 3, 100]);
    expect(other.client.lastSeq("r")).toBe(4);
    expect(other.errors).toEqual([]);

    // The connection survived, and may send again a moment later.
    await new Promise((resolve) => setTimeout(resolve, 400));
    flooder.client.emit("r", "note", { n: 6 });
    await expect.poll(() => other.notes).toEqual([1, 2, 3, 100, 6]);
  });

  it("asks onEmit only about emits within the limit, and counts the ones it refuses", async () => {
    const asked: number[] = [];
    const connect = await start({
      maxEmitsPerSecond: 2,
      onEmit: ({ data }) => {
        asked.push(data.n);
        return false;
      },
    });
    const { client, errors } = await connect();
    for (let n = 1; n <= 4; n++) client.emit("r", "note", { n });
    await expect.poll(() => errors.length).toBe(4);
    expect(errors.map(({ code }) => code)).toEqual([
      "emit_forbidden",
      "emit_forbidden",
      "rate_limited",
      "rate_limited",
    ]);
    expect(asked).toEqual([1, 2]);
  });

  it("keeps a flood out of the moderation queue", async () => {
    const submitted: number[] = [];
    const connect = await start({
      maxEmitsPerSecond: 2,
      onModeration: ({ data }) => void submitted.push(data.n),
    });
    const { client, errors } = await connect();
    for (let n = 1; n <= 5; n++) client.emit("r", "question", { n });
    await expect.poll(() => errors.length).toBe(3);
    expect(submitted).toEqual([1, 2]);
  });

  it("does not count joins, so a client may return to many rooms at once", async () => {
    const connect = await start({ maxEmitsPerSecond: 1 });
    const { client, errors, notes } = await connect();
    await Promise.all(Array.from({ length: 20 }, (_, i) => client.join(`room-${i}`)));
    client.emit("r", "note", { n: 1 });
    await expect.poll(() => notes).toEqual([1]);
    expect(errors).toEqual([]);
  });

  it("gives one person one limit on all of their connections, also after a reconnect", async () => {
    const connect = await start({ maxEmitsPerMinute: { note: 3 }, limitBy: ({ url }) => url });
    const [phone, laptop, other] = [
      await connect("ann"),
      await connect("ann"),
      await connect("bo"),
    ];
    phone.client.emit("r", "note", { n: 1 });
    phone.client.emit("r", "note", { n: 2 });
    await expect.poll(() => other.notes).toEqual([1, 2]);
    laptop.client.emit("r", "note", { n: 3 });
    laptop.client.emit("r", "note", { n: 4 });
    await expect.poll(() => laptop.errors).toEqual([{ code: "rate_limited", roomId: "r" }]);
    phone.client.close();
    laptop.client.close();

    const back = await connect("ann");
    back.client.emit("r", "note", { n: 5 });
    await expect.poll(() => back.errors).toEqual([{ code: "rate_limited", roomId: "r" }]);
    other.client.emit("r", "note", { n: 100 });
    await expect.poll(() => other.notes).toEqual([1, 2, 3, 100]);
  });

  it("holds one event to a limit per minute and leaves the others alone", async () => {
    const submitted: number[] = [];
    const connect = await start({
      maxEmitsPerMinute: { question: 2 },
      onModeration: ({ data }) => void submitted.push(data.n),
    });
    const { client, errors, notes } = await connect();
    for (let n = 1; n <= 4; n++) {
      client.emit("r", "question", { n });
      client.emit("r", "note", { n });
    }
    await expect.poll(() => notes).toEqual([1, 2, 3, 4]);
    expect(submitted).toEqual([1, 2]);
    expect(errors.map(({ code }) => code)).toEqual(["rate_limited", "rate_limited"]);
  });

  it.each([
    { how: "gives no name", limitBy: () => undefined, failures: 0 },
    {
      how: "throws",
      limitBy: () => {
        throw new Error("no session");
      },
      failures: 3,
    },
    // What a JavaScript caller could return by mistake. Each promise would be a new person.
    { how: "is async", limitBy: () => JSON.parse("{}"), failures: 3 },
  ])("limits the connection by itself if limitBy $how", async ({ limitBy, failures }) => {
    const failed: unknown[] = [];
    const connect = await start({
      maxEmitsPerSecond: 2,
      limitBy,
      onHookError: (error) => failed.push(error),
    });
    const flooder = await connect();
    const other = await connect();
    for (let n = 1; n <= 3; n++) flooder.client.emit("r", "note", { n });
    await expect.poll(() => flooder.errors).toHaveLength(1);
    expect(failed).toHaveLength(failures);
    other.client.emit("r", "note", { n: 100 });
    await expect.poll(() => other.notes).toEqual([1, 2, 100]);
  });

  it("refuses a limit per minute that is off or names no event", async () => {
    await expect(start({ maxEmitsPerMinute: { note: 0 } })).rejects.toThrow(RangeError);
    const typo = JSON.parse('{ "qestion": 3 }');
    await expect(start({ maxEmitsPerMinute: typo })).rejects.toThrow(/unknown event "qestion"/);
  });
});
