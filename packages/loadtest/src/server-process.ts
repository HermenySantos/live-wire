import { once } from "node:events";
import { createServer } from "node:http";
import { setImmediate as nextTurn, setTimeout as sleep } from "node:timers/promises";
import { natsAdapter } from "@live-wire/nats";
import { redisAdapter } from "@live-wire/redis";
import {
  createLiveWireServer,
  type LiveWireMetrics,
  type LiveWireServer,
  type RejoinReport,
} from "@live-wire/server";
import { z } from "zod";
import { type BrokerKind, brokerKindSchema } from "./broker.ts";
import { events, nowMs, roomName } from "./events.ts";
import { method, serve } from "./rpc.ts";
import { Samples } from "./stats.ts";
import { measureUsage } from "./usage.ts";

/** The server's state at one moment of a broadcast. */
export interface Moment extends LiveWireMetrics {
  /** Since the broadcast started. */
  readonly ms: number;
  /** Events broadcast so far, over all rooms. */
  readonly sent: number;
  readonly rssBytes: number;
}

const SAMPLE_EVERY_MS = 100;

const HOST = "127.0.0.1";

let server: LiveWireServer<typeof events.schemas> | undefined;
const rejoins: RejoinReport[] = [];
let usage = measureUsage();

function adapterFor({ kind, url }: { kind: BrokerKind; url: string }) {
  if (kind === "redis") return redisAdapter({ url });
  return natsAdapter({ servers: url, storage: kind === "nats" ? "file" : "memory" });
}

function running(): LiveWireServer<typeof events.schemas> {
  if (!server) throw new Error("Call start first");
  return server;
}

const methods = {
  start: method(
    z.object({
      highWaterMarkBytes: z.number().optional(),
      replayBufferSize: z.number().optional(),
      roomGraceMs: z.number().optional(),
      heartbeatMs: z.number().optional(),
      /** Connections the kernel may hold until Node accepts them. Node's default is 511. */
      backlog: z.number().optional(),
      /** Share rooms through this. Without it, they stay in this process. */
      broker: z.object({ kind: brokerKindSchema, url: z.string() }).optional(),
    }),
    async ({ highWaterMarkBytes, replayBufferSize, roomGraceMs, heartbeatMs, backlog, broker }) => {
      const http = createServer();
      http.listen({ port: 0, host: HOST, ...(backlog === undefined ? {} : { backlog }) });
      await once(http, "listening");
      server = await createLiveWireServer({
        events,
        server: http,
        // Leaving an option out tests the server's own default.
        ...(highWaterMarkBytes === undefined ? {} : { highWaterMarkBytes }),
        ...(replayBufferSize === undefined ? {} : { replayBufferSize }),
        ...(roomGraceMs === undefined ? {} : { roomGraceMs }),
        ...(heartbeatMs === undefined ? {} : { heartbeatMs }),
        ...(broker === undefined ? {} : { adapter: adapterFor(broker) }),
        onRejoin: (report) => rejoins.push(report),
      });
      return `ws://${HOST}:${server.port}`;
    },
  ),

  /** Memory in use after a full garbage collection. */
  memory: method(z.object({}), async () => {
    for (let i = 0; i < 3; i++) {
      globalThis.gc?.();
      await sleep(50);
    }
    const { rss, heapUsed, external } = process.memoryUsage();
    return { rss, heapUsed, external };
  }),

  /**
   * Broadcast to each room `perSecond` times a second. Rooms take turns, so the events are
   * spread evenly over each second. Several servers can split the events between them.
   */
  broadcast: method(
    z.object({
      rooms: z.number(),
      perSecond: z.number(),
      bytes: z.number(),
      seconds: z.number(),
      /** This server sends every `of`th event, starting with number `index`. */
      share: z.object({ index: z.number(), of: z.number() }).default({ index: 0, of: 1 }),
    }),
    async ({ rooms, perSecond, bytes, seconds, share }) => {
      const { broadcast, metrics } = running();
      const pad = "x".repeat(bytes);
      const total = Math.round((rooms * perSecond * seconds) / share.of);
      const everyMs = (1000 * share.of) / (rooms * perSecond);
      const used = measureUsage();
      const start = nowMs();
      let sent = 0;
      const moments: Moment[] = [];
      const sample = () =>
        moments.push({
          ms: nowMs() - start,
          sent,
          rssBytes: process.memoryUsage.rss(),
          ...metrics(),
        });
      const sampling = setInterval(sample, SAMPLE_EVERY_MS);

      while (sent < total) {
        const due = Math.min(total, Math.floor((nowMs() - start) / everyMs) + 1);
        while (sent < due) {
          // Stamped with the time it was due, not the time it went out. A server that falls
          // behind sends late, and stamping it late too would hide exactly that delay.
          const sentAt = start + sent * everyMs;
          const room = roomName((sent * share.of + share.index) % rooms);
          void broadcast(room, "tick", { sentAt, pad });
          sent += 1;
        }
        const wait = start + sent * everyMs - nowMs();
        if (wait >= 1) await sleep(wait);
        else await nextTurn();
      }
      sample();
      clearInterval(sampling);
      return { sent, moments, tookMs: nowMs() - start, ...used() };
    },
  ),

  /** Broadcast `count` events to every room without a pause, in one turn of the event loop. */
  burst: method(
    z.object({ rooms: z.number(), count: z.number(), bytes: z.number() }),
    ({ rooms, count, bytes }) => {
      const pad = "x".repeat(bytes);
      for (let i = 0; i < count * rooms; i++) {
        void running().broadcast(roomName(i % rooms), "tick", { sentAt: nowMs(), pad });
      }
    },
  ),

  /**
   * Broadcast to each room as fast as the adapter hands out seqs, with `inFlight` broadcasts
   * waiting for theirs at any time. Resolves with how long each one waited.
   */
  flood: method(
    z.object({
      rooms: z.number(),
      inFlight: z.number(),
      bytes: z.number(),
      seconds: z.number(),
    }),
    async ({ rooms, inFlight, bytes, seconds }) => {
      const { broadcast } = running();
      const pad = "x".repeat(bytes);
      const waits = new Samples();
      const used = measureUsage();
      const end = nowMs() + seconds * 1000;
      let next = 0;
      const keepSending = async () => {
        for (let sentAt = nowMs(); sentAt < end; sentAt = nowMs()) {
          const seq = await broadcast(roomName(next++ % rooms), "tick", { sentAt, pad });
          if (seq === 0) throw new Error("the room is gone");
          waits.add(nowMs() - sentAt);
        }
      };
      await Promise.all(Array.from({ length: inFlight }, keepSending));
      return { waits: waits.take(), ...used() };
    },
  ),

  /** How busy this process was since the last call. */
  usage: method(z.object({}), () => {
    const result = usage();
    usage = measureUsage();
    return result;
  }),

  metrics: method(z.object({}), () => running().metrics()),

  roomSizes: method(z.object({ rooms: z.number() }), ({ rooms }) =>
    Array.from({ length: rooms }, (_, i) => running().roomSize(roomName(i))),
  ),

  /** Every rejoin since the last call. */
  takeRejoins: method(z.object({}), () => rejoins.splice(0)),
};

export type ServerMethods = typeof methods;

serve(methods);
