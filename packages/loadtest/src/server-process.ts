import { once } from "node:events";
import { createServer } from "node:http";
import { setImmediate as nextTurn, setTimeout as sleep } from "node:timers/promises";
import {
  createLiveWireServer,
  type LiveWireMetrics,
  type LiveWireServer,
  type RejoinReport,
} from "@live-wire/server";
import { z } from "zod";
import { events, nowMs, roomName } from "./events.ts";
import { method, serve } from "./rpc.ts";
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
      /** Connections the kernel may hold until Node accepts them. Node's default is 511. */
      backlog: z.number().optional(),
    }),
    async ({ highWaterMarkBytes, replayBufferSize, roomGraceMs, backlog }) => {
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
   * spread evenly over each second.
   */
  broadcast: method(
    z.object({
      rooms: z.number(),
      perSecond: z.number(),
      bytes: z.number(),
      seconds: z.number(),
    }),
    async ({ rooms, perSecond, bytes, seconds }) => {
      const { broadcast, metrics } = running();
      const pad = "x".repeat(bytes);
      const total = Math.round(rooms * perSecond * seconds);
      const everyMs = 1000 / (rooms * perSecond);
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
          broadcast(roomName(sent % rooms), "tick", { sentAt, pad });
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
        running().broadcast(roomName(i % rooms), "tick", { sentAt: nowMs(), pad });
      }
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
