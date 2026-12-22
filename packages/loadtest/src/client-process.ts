import { setTimeout as sleep } from "node:timers/promises";
import { createLiveWireClient } from "@live-wire/client";
import { z } from "zod";
import { events, nowMs, roomName } from "./events.ts";
import { Network } from "./network.ts";
import { method, serve } from "./rpc.ts";
import { Samples } from "./stats.ts";
import { measureUsage } from "./usage.ts";

const JOIN_TIMEOUT_MS = 30_000;

/** What one client went through since it was last cut off. */
interface Comeback {
  /** Wall clock, to compare with the `ts` that the server puts on events. */
  readonly openedAtTs: number;
  readonly openedAt: number;
  /** When the last event issued before the comeback arrived. */
  lastReplayAt: number;
}

/** Clients that share a network and are measured together. */
class Group {
  readonly network = new Network();
  readonly latencies = new Samples();
  readonly openMs = new Samples();
  readonly joinMs = new Samples();
  /** From the network coming back to a client being connected again. */
  readonly returnMs = new Samples();
  readonly comebacks = new Set<{ current: Comeback | undefined }>();
  restoredAt = 0;
  resyncs = 0;
  drops = 0;

  /** Connect one client and join its room. Times count from `dueAt`. */
  async connect(url: string, room: number, dueAt: number): Promise<void> {
    const client = createLiveWireClient({ url, events, WebSocket: this.network.WebSocket });
    const comeback: { current: Comeback | undefined } = { current: undefined };
    this.comebacks.add(comeback);
    let hasOpened = false;
    let isOpen = false;

    client.onStatus(({ state }) => {
      // Every failed attempt also reports "reconnecting". Only the first one is a drop.
      if (state === "reconnecting" && isOpen) {
        this.drops += 1;
        comeback.current = undefined;
      }
      isOpen = state === "open";
      if (!isOpen) return;
      const openedAt = nowMs();
      if (!hasOpened) {
        hasOpened = true;
        this.openMs.add(openedAt - dueAt);
        return;
      }
      this.returnMs.add(openedAt - this.restoredAt);
      comeback.current = { openedAtTs: Date.now(), openedAt, lastReplayAt: openedAt };
    });
    client.on("tick", ({ sentAt }, { ts }) => {
      const now = nowMs();
      this.latencies.add(now - sentAt);
      if (comeback.current && ts < comeback.current.openedAtTs) comeback.current.lastReplayAt = now;
    });
    client.onResync(() => {
      this.resyncs += 1;
    });
    await client.join(roomName(room));
    this.joinMs.add(nowMs() - dueAt);
  }

  /** The results so far. Starts counting again from zero. */
  take() {
    const catchUpMs = new Samples();
    for (const { current } of this.comebacks) {
      if (current) catchUpMs.add(current.lastReplayAt - current.openedAt);
    }
    const { resyncs, drops } = this;
    this.resyncs = 0;
    this.drops = 0;
    return {
      latencies: this.latencies.take(),
      openMs: this.openMs.take(),
      joinMs: this.joinMs.take(),
      returnMs: this.returnMs.take(),
      catchUpMs: catchUpMs.take(),
      resyncs,
      drops,
    };
  }
}

const groups = new Map<string, Group>();

function groupNamed(name: string): Group {
  let group = groups.get(name);
  if (!group) {
    group = new Group();
    groups.set(name, group);
  }
  return group;
}

let usage = measureUsage();

const inGroup = z.object({ group: z.string() });

const methods = {
  /**
   * Connect `clients` clients, spread evenly over `overMs`, and wait until they are all in a
   * room. Resolves with how many did not make it within 30 seconds.
   */
  join: method(
    inGroup.extend({
      /** One for each server. Every room gets clients on all of them. */
      urls: z.array(z.string()),
      firstClient: z.number(),
      clients: z.number(),
      overMs: z.number(),
      firstRoom: z.number(),
      rooms: z.number(),
    }),
    async ({ group: name, urls, firstClient, clients, overMs, firstRoom, rooms }) => {
      const group = groupNamed(name);
      const start = nowMs();
      let joined = 0;
      const joins: Promise<void>[] = [];
      for (let i = 0; i < clients; i++) {
        // Counted from when the client was meant to connect, so a harness that cannot open
        // sockets fast enough makes the numbers worse and not better.
        const dueAt = start + (i * overMs) / clients;
        const wait = dueAt - nowMs();
        if (wait > 0) await sleep(wait);
        const client = firstClient + i;
        const room = firstRoom + (client % rooms);
        const url = urls[Math.floor(client / rooms) % urls.length] ?? "";
        const join = group.connect(url, room, dueAt);
        joins.push(join.then(() => void joined++));
      }
      await Promise.race([Promise.all(joins), sleep(JOIN_TIMEOUT_MS, undefined, { ref: false })]);
      return clients - joined;
    },
  ),

  /** Take the group's network away for `ms`. Resolves right after the cut. */
  cut: method(inGroup.extend({ ms: z.number() }), ({ group: name, ms }) => {
    const group = groupNamed(name);
    group.network.cut();
    setTimeout(() => {
      group.restoredAt = nowMs();
      group.network.restore();
    }, ms);
  }),

  stall: method(inGroup, ({ group }) => groupNamed(group).network.stall()),

  take: method(inGroup, ({ group }) => groupNamed(group).take()),

  /** How busy this process was since the last call. */
  usage: method(z.object({}), () => {
    const result = usage();
    usage = measureUsage();
    return result;
  }),
};

export type ClientMethods = typeof methods;

serve(methods);
