import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer, MemoryAdapter } from "../src/index.ts";

const events = defineEvents(
  { chat: z.string(), question: z.string() },
  { question: { moderated: true } },
);
type Events = typeof events.schemas;

/** Rooms in this process, behind a connection that can be cut. */
class Flaky extends MemoryAdapter {
  down = false;
  #check() {
    if (this.down) throw new Error("out of reach");
  }
  override async open(...args: Parameters<MemoryAdapter["open"]>) {
    this.#check();
    return super.open(...args);
  }
  override async append(...args: Parameters<MemoryAdapter["append"]>) {
    this.#check();
    return super.append(...args);
  }
  override async submit(...args: Parameters<MemoryAdapter["submit"]>) {
    this.#check();
    return super.submit(...args);
  }
  override async approve(...args: Parameters<MemoryAdapter["approve"]>) {
    this.#check();
    return super.approve(...args);
  }
}

describe("a server whose adapter fails", () => {
  let server: LiveWireServer<Events>;
  let adapter: Flaky;
  let errors: unknown[];
  const clients: LiveWireClient<Events>[] = [];

  async function start() {
    errors = [];
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      onJoin: () => "moderator",
      onAdapterError: (error) => errors.push(error),
      adapter: (context) => {
        adapter = new Flaky(context);
        return adapter;
      },
    });
  }

  function connect() {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 5, maxDelayMs: 10 },
    });
    clients.push(client);
    const codes: string[] = [];
    client.onError(({ code }) => codes.push(code));
    const heard: string[] = [];
    client.on("chat", (text) => heard.push(text));
    return { client, codes, heard };
  }

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it("tells the sender that an emit or a decision may be lost, and carries on", async () => {
    await start();
    const { client, codes, heard } = connect();
    let waiting: readonly { id: string }[] = [];
    client.onPending(({ items }) => {
      waiting = items;
    });
    await client.join("r");
    client.emit("r", "question", "why?");
    await expect.poll(() => waiting.length).toBe(1);

    adapter.down = true;
    client.emit("r", "chat", "lost");
    client.emit("r", "question", "lost too");
    client.approve("r", waiting[0]?.id ?? "");
    await expect.poll(() => codes).toEqual(Array(3).fill("unavailable"));
    expect(errors).toHaveLength(3);

    adapter.down = false;
    client.emit("r", "chat", "back");
    await expect.poll(() => heard).toEqual(["back"]);
    expect(waiting).toHaveLength(1);
  });

  it("lets a join wait until the adapter is back, through the client's own retries", async () => {
    await start();
    adapter.down = true;
    const { client, codes } = connect();
    const joined = client.join("r");
    await expect.poll(() => errors.length).toBeGreaterThan(2);
    adapter.down = false;
    expect(await joined).toEqual({ seq: 0 });
    expect(server.roomSize("r")).toBe(1);
    expect(codes).toEqual([]);
  });

  it("rejects a broadcast, and survives one that nobody awaits", async () => {
    await start();
    adapter.down = true;
    void server.broadcast("r", "chat", "a");
    await expect(server.broadcast("r", "chat", "b")).rejects.toThrow("out of reach");
    expect(errors).toHaveLength(2);
  });
});
