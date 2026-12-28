import { createLiveWireClient, type LiveWireClient, type PendingEvent } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  type AdapterFactory,
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

export const events = defineEvents(
  { chat: z.string(), question: z.string() },
  { question: { moderated: true } },
);
export type Events = typeof events.schemas;
type Options = Partial<LiveWireServerOptions<Events>>;

/** Servers that share their rooms, and clients, for one test. `adapter` is called per server. */
export function cluster(adapter: () => AdapterFactory) {
  const servers: LiveWireServer<Events>[] = [];
  const clients: LiveWireClient<Events>[] = [];
  const errors: unknown[] = [];

  async function start(options: Options = {}): Promise<LiveWireServer<Events>> {
    const server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      // These tests are about the adapter, and some emit a lot at once.
      maxEmitsPerSecond: 1000,
      onJoin: ({ request }) => (request.url?.endsWith("mod") ? "moderator" : true),
      onAdapterError: (error) => errors.push(error),
      adapter: adapter(),
      ...options,
    });
    servers.push(server);
    return server;
  }

  function connect({ port }: LiveWireServer<Events>, user = "ann") {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${port}/?user=${user}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 20, maxDelayMs: 50 },
    });
    clients.push(client);
    const heard: string[] = [];
    client.on("chat", (text, { seq }) => heard.push(`${seq}:${text}`));
    client.on("question", (text, { seq }) => heard.push(`${seq}:${text}`));
    const codes: string[] = [];
    client.onError(({ code }) => codes.push(code));
    const decisions: string[] = [];
    client.onDecision(({ emitId, decision }) => decisions.push(`${emitId}:${decision}`));
    const resyncs: number[] = [];
    client.onResync(({ seq }) => resyncs.push(seq));
    let queue: readonly PendingEvent<Events>[] = [];
    client.onPending(({ items }) => {
      queue = items;
    });
    const waiting = () => queue.map(({ data }) => data);
    const find = (text: string) => queue.find(({ data }) => data === text)?.id ?? "missing";
    return { client, heard, codes, decisions, resyncs, waiting, find };
  }

  async function join(server: LiveWireServer<Events>, user?: string, roomId = "r") {
    const connected = connect(server, user);
    await connected.client.join(roomId);
    return connected;
  }

  async function stop(): Promise<void> {
    for (const client of clients.splice(0)) client.close();
    await Promise.all(servers.splice(0).map((server) => server.close()));
    errors.length = 0;
  }

  return { start, connect, join, stop, errors };
}
