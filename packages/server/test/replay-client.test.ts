import {
  createLiveWireClient,
  type LiveWireClient,
  type ResyncNeeded,
  type WebSocketConstructor,
  type WebSocketLike,
} from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer } from "../src/index.ts";

const events = defineEvents({ tick: z.object({ n: z.number().int() }) });
type Events = typeof events.schemas;

/**
 * A real `ws` socket that loses one event frame on the way in, the way a lossy hop or a
 * dropping proxy would. Everything else passes through untouched.
 */
function lossyWebSocket(dropSeq: number): WebSocketConstructor {
  return class LossySocket implements WebSocketLike {
    readonly #socket: WebSocket;
    #dropped = false;

    constructor(url: string, protocols: string[]) {
      this.#socket = new WebSocket(url, protocols);
    }
    get readyState(): number {
      return this.#socket.readyState;
    }
    get protocol(): string {
      return this.#socket.protocol;
    }
    send(data: string): void {
      this.#socket.send(data);
    }
    close(code?: number, reason?: string): void {
      this.#socket.close(code, reason);
    }
    addEventListener(
      type: string,
      listener: (event: { data: unknown; code: number }) => void,
    ): void {
      if (type !== "message") {
        this.#socket.on(type, (code: unknown) =>
          listener({ data: undefined, code: typeof code === "number" ? code : 0 }),
        );
        return;
      }
      this.#socket.on("message", (raw) => {
        const text = raw.toString();
        if (
          !this.#dropped &&
          text.includes('"kind":"event"') &&
          text.includes(`"seq":${dropSeq},`)
        ) {
          this.#dropped = true;
          return;
        }
        listener({ data: text, code: 0 });
      });
    }
  };
}

describe("replay with the real client", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];

  async function connect(WebSocketImpl: WebSocketConstructor = WebSocket) {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}`,
      events,
      WebSocket: WebSocketImpl,
    });
    clients.push(client);
    await client.ready;
    const seen: number[] = [];
    client.on("tick", (_data, meta) => seen.push(meta.seq));
    return { client, seen };
  }

  function tick(count: number): void {
    for (let i = 0; i < count; i++) server.broadcast("stage", "tick", { n: i });
  }

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it("catches a dropped client up in seq order, then streams live events", async () => {
    server = await createLiveWireServer({ events, port: 0, host: "127.0.0.1" });
    const first = await connect();
    await first.client.join("stage");
    tick(3);
    await expect.poll(() => first.seen).toEqual([1, 2, 3]);

    // The socket drops. Events keep coming while the room waits out its grace period.
    first.client.close();
    await expect.poll(() => server.roomSize("stage")).toBe(0);
    tick(3);

    const again = await connect();
    await again.client.join("stage", { sinceSeq: first.client.lastSeq("stage") });
    tick(1);
    await expect.poll(() => again.seen).toEqual([4, 5, 6, 7]);
  });

  it("delivers each event once when a gap replay overlaps live events", async () => {
    server = await createLiveWireServer({ events, port: 0, host: "127.0.0.1" });
    const { client, seen } = await connect(lossyWebSocket(2));
    await client.join("stage");

    // Seq 2 is lost, so 3 and 4 arrive after a gap. The client holds them back, rejoins
    // from seq 1 and gets 2, 3 and 4 replayed, overlapping the live frames it already saw.
    tick(4);
    await expect.poll(() => seen).toEqual([1, 2, 3, 4]);
    tick(1);
    await expect.poll(() => seen).toEqual([1, 2, 3, 4, 5]);
    expect(client.lastSeq("stage")).toBe(5);
  });

  it("tells the app to resync when the replay window has moved on", async () => {
    server = await createLiveWireServer({
      events,
      port: 0,
      host: "127.0.0.1",
      replayBufferSize: 2,
    });
    const first = await connect();
    await first.client.join("stage");
    tick(1);
    await expect.poll(() => first.seen).toEqual([1]);
    first.client.close();
    await expect.poll(() => server.roomSize("stage")).toBe(0);
    tick(5);

    const again = await connect();
    const resyncs: ResyncNeeded[] = [];
    again.client.onResync((resync) => resyncs.push(resync));
    await again.client.join("stage", { sinceSeq: 1 });
    tick(1);

    await expect.poll(() => again.seen).toEqual([7]);
    expect(resyncs).toEqual([{ roomId: "stage", seq: 6 }]);
  });
});
