import { randomUUID } from "node:crypto";
import type {
  AcceptedEvent,
  Adapter,
  AdapterContext,
  AdapterFactory,
  Peers,
  PendingItem,
  Removal,
  RoomListener,
  RoomView,
  Submission,
} from "@live-wire/server";
import { createClient, type RedisClientOptions } from "@redis/client";
import { z } from "zod";
import { encodeEvent, parseChange, removalSchema, snapshotSchema } from "./messages.ts";
import { RoomMirror } from "./room-mirror.ts";
import { scripts } from "./scripts.ts";

export interface RedisAdapterOptions {
  /** For example `redis://localhost:6379`, or `rediss://user:password@host:6380` for TLS. */
  readonly url: string;
  /**
   * Starts every key and channel. Defaults to `live-wire`. Applications that share a Redis need
   * different ones, or their rooms mix. Channels are shared by all databases of one Redis.
   */
  readonly prefix?: string;
  /**
   * How often this server tells Redis that its rooms are still in use, in ms, and checks that it
   * missed nothing. Defaults to 10 seconds. A room outlives a crashed server by `roomGraceMs`
   * plus up to twice this time.
   */
  readonly renewEveryMs?: number;
}

/** How long a command may take before the caller is told that it failed. */
const COMMAND_TIMEOUT_MS = 5000;
/** A connection that is silent for longer than this, pings included, is replaced. */
const SILENCE_MS = 15_000;
/** How much of the log of removals is kept, for servers that lost their connection for a while. */
const REMOVALS_KEPT = 10_000;
const REMOVALS_KEPT_MS = 24 * 60 * 60 * 1000;

function connectionOptions(url: string) {
  return {
    url,
    // Fail at once while disconnected. A vote that waits for Redis to come back would be counted
    // long after its sender gave up on it.
    disableOfflineQueue: true,
    commandOptions: { timeout: COMMAND_TIMEOUT_MS, rejectInFlight: true },
    pingInterval: SILENCE_MS / 3,
    socket: {
      socketTimeout: SILENCE_MS,
      // Keep trying, whatever the reason. The jitter keeps a fleet of servers from returning
      // in step.
      reconnectStrategy: (retries: number) =>
        Math.min(2000, 50 * 2 ** Math.min(retries, 6)) * (0.5 + Math.random() / 2),
    },
  } satisfies RedisClientOptions;
}

const countSchema = z.number().int();

/**
 * Share rooms between servers through one Redis. Give every server the same options. The server
 * starts once it is connected, and keeps trying until then. See ADR 0002 for the design.
 */
export function redisAdapter(options: RedisAdapterOptions): AdapterFactory {
  return async (context) => {
    const adapter = new RedisAdapter(options, context);
    await adapter.connect();
    return adapter;
  };
}

class RedisAdapter implements Adapter, Peers {
  readonly peers = this;
  /** Tells this server's own messages from those of others. */
  readonly #serverId = randomUUID();
  readonly #context: AdapterContext;
  readonly #prefix: string;
  readonly #renewEveryMs: number;
  readonly #commands;
  /** Redis allows little else on a connection that has subscriptions. */
  readonly #subscriber;
  /** The rooms that are open on this server, by channel. */
  readonly #mirrors = new Map<string, RoomMirror>();
  /** Channels that could not be unsubscribed from. */
  readonly #strays = new Set<string>();
  /** The last removal that this server has read. Undefined until it has started. */
  #lastRemoval: string | undefined;
  /** Reads of the log of removals, one after the other. */
  #reading: Promise<void> = Promise.resolve();
  #renewal: ReturnType<typeof setInterval> | undefined;

  constructor(options: RedisAdapterOptions, context: AdapterContext) {
    const { url, prefix = "live-wire", renewEveryMs = 10_000 } = options;
    if (!Number.isInteger(renewEveryMs) || renewEveryMs < 1) {
      throw new RangeError(`renewEveryMs must be a positive integer, got ${renewEveryMs}`);
    }
    this.#context = context;
    this.#prefix = prefix;
    this.#renewEveryMs = renewEveryMs;
    this.#commands = createClient({ ...connectionOptions(url), scripts });
    this.#subscriber = createClient(connectionOptions(url));
    // First in line on every new connection. A script that Redis does not know is sent again in
    // full, and could then end up behind a later event from the same client.
    this.#commands.on("ready", () => {
      const loads = Object.values(scripts).map(({ SCRIPT }) => this.#commands.scriptLoad(SCRIPT));
      Promise.all(loads).catch(context.onError);
    });
    for (const client of [this.#commands, this.#subscriber]) {
      client.on("error", context.onError);
      // Changes were missed while a connection was down, and Redis may have lost data. Whichever
      // connection comes back last starts the sync that works.
      client.on("ready", () => this.#syncAll());
    }
  }

  async connect(): Promise<void> {
    await Promise.all([this.#commands.connect(), this.#subscriber.connect()]);
    try {
      await this.#subscriber.subscribe(this.#usageChannel, this.#onUsage);
      await this.#subscriber.subscribe(this.#removals, () => this.#onRemoval());
      // Nobody is connected to this server yet, so what was removed before does not concern it.
      const latest = await this.#commands.xRevRange(this.#removals, "+", "-", { COUNT: 1 });
      this.#lastRemoval = latest?.[0]?.id ?? "0-0";
    } catch (error) {
      await this.close();
      throw error;
    }
    this.#renewal = setInterval(() => this.#syncAll(), this.#renewEveryMs);
    this.#renewal.unref();
  }

  async open(roomId: string, listener: RoomListener): Promise<RoomView> {
    const { replayBufferSize, roomGraceMs, onError } = this.#context;
    const keys = this.#keys(roomId);
    // Two renewals may fail before a room with members is in its grace period.
    const ttl = String(roomGraceMs + 2 * this.#renewEveryMs);
    const mirror = new RoomMirror(
      roomId,
      replayBufferSize,
      listener,
      async ({ epoch, rev, seq }) => {
        const args = [epoch, String(rev), String(seq), randomUUID(), ttl];
        return snapshotSchema.parse(await this.#commands.sync(keys, args));
      },
      onError,
    );
    const channel = this.#channel(roomId);
    this.#mirrors.set(channel, mirror);
    try {
      // Subscribing first leaves no moment in which a change is in neither.
      await this.#subscriber.subscribe(channel, this.#onMessage);
      await mirror.sync();
    } catch (error) {
      this.release(roomId);
      throw error;
    }
    return mirror.view;
  }

  /** Without renewals the room expires by itself, unless another server has it open. */
  release(roomId: string): void {
    const channel = this.#channel(roomId);
    this.#mirrors.delete(channel);
    this.#unsubscribe(channel);
  }

  async refresh(roomId: string): Promise<void> {
    await this.#mirrors.get(this.#channel(roomId))?.refresh();
  }

  async append(roomId: string, event: AcceptedEvent): Promise<number> {
    const args = [encodeEvent(event), String(this.#context.replayBufferSize)];
    const append = async () =>
      countSchema.parse(await this.#commands.append(this.#keys(roomId), this.#args(roomId, args)));
    return (await append()) || (await this.#recreated(roomId, append)) || 0;
  }

  async submit(roomId: string, submission: Submission): Promise<"queued" | "full"> {
    const mirror = this.#mirrors.get(this.#channel(roomId));
    const { id } = submission;
    const args = [id, encodeEvent(submission), String(this.#context.maxPendingPerRoom)];
    const submit = async () =>
      countSchema.parse(await this.#commands.submit(this.#keys(roomId), this.#args(roomId, args)));
    mirror?.expect(submission);
    let result: number | undefined;
    try {
      result = await submit();
      if (result === -1) result = await this.#recreated(roomId, submit);
      if (result === undefined || result === -1) throw new Error(`Room "${roomId}" is not open`);
    } finally {
      if (result !== 1) mirror?.forget(id);
    }
    return result === 1 ? "queued" : "full";
  }

  async approve(roomId: string, item: PendingItem, ts: number): Promise<number | undefined> {
    const seq = await this.#decide(roomId, item, encodeEvent({ ...item, ts }));
    return seq === -1 ? undefined : seq;
  }

  async reject(roomId: string, item: PendingItem): Promise<boolean> {
    return (await this.#decide(roomId, item, "")) !== -1;
  }

  async shareUsage(usage: string): Promise<void> {
    await this.#commands.publish(this.#usageChannel, `${this.#serverId} ${usage}`);
  }

  async remove({ roomId, person }: Removal): Promise<void> {
    const kept = [String(REMOVALS_KEPT), String(REMOVALS_KEPT_MS)];
    const args = [this.#removals, this.#serverId, roomId, person, ...kept];
    await this.#commands.remove([this.#removals], args);
  }

  async close(): Promise<void> {
    clearInterval(this.#renewal);
    this.#mirrors.clear();
    for (const client of [this.#commands, this.#subscriber]) {
      // `close` waits for what was sent, which a lost connection would never answer.
      if (client.isReady) await client.close();
      else client.destroy();
    }
  }

  async #decide(roomId: string, { id }: PendingItem, event: string): Promise<number> {
    const args = [id, event, String(this.#context.replayBufferSize)];
    return countSchema.parse(
      await this.#commands.decide(this.#keys(roomId), this.#args(roomId, args)),
    );
  }

  /**
   * Redis does not know the room. If it is open here, Redis has lost it, and a sync creates it
   * again. Then try once more.
   */
  async #recreated(roomId: string, retry: () => Promise<number>): Promise<number | undefined> {
    const mirror = this.#mirrors.get(this.#channel(roomId));
    if (!mirror) return undefined;
    await mirror.refresh();
    return retry();
  }

  readonly #onMessage = (message: string, channel: string): void => {
    try {
      this.#mirrors.get(channel)?.receive(parseChange(message));
    } catch (error) {
      this.#context.onError(error);
    }
  };

  readonly #onUsage = (message: string): void => {
    const space = message.indexOf(" ");
    if (message.slice(0, space) === this.#serverId) return;
    try {
      this.#context.onUsage(message.slice(space + 1));
    } catch (error) {
      this.#context.onError(error);
    }
  };

  #onRemoval(): void {
    this.#reading = this.#reading
      .then(() => this.#readRemovals())
      .catch((error: unknown) => this.#context.onError(error));
  }

  /** Read on from the last one. A message that says so may get lost, but not what it is about. */
  async #readRemovals(): Promise<void> {
    if (this.#lastRemoval === undefined) return;
    const log = await this.#commands.xRead({ key: this.#removals, id: this.#lastRemoval });
    for (const { id, message } of log?.[0]?.messages ?? []) {
      this.#lastRemoval = id;
      try {
        const { from, ...removal } = removalSchema.parse(message);
        if (from !== this.#serverId) this.#context.onRemoval(removal);
      } catch (error) {
        this.#context.onError(error);
      }
    }
  }

  #syncAll(): void {
    if (!this.#commands.isReady || !this.#subscriber.isReady) return;
    this.#onRemoval();
    for (const channel of this.#strays) {
      this.#strays.delete(channel);
      if (!this.#mirrors.has(channel)) this.#unsubscribe(channel);
    }
    const syncs = [...this.#mirrors.values()].map((mirror) => mirror.sync());
    void Promise.allSettled(syncs).then((results) => {
      // One is enough: they all fail for the same reason, and there may be thousands.
      const failed = results.find((result) => result.status === "rejected");
      if (failed) this.#context.onError(failed.reason);
    });
  }

  #unsubscribe(channel: string): void {
    this.#subscriber.unsubscribe(channel, this.#onMessage).catch(() => this.#strays.add(channel));
  }

  #args(roomId: string, args: readonly string[]): string[] {
    return [this.#channel(roomId), ...args];
  }

  // No braces, so no room can have the same name.
  get #usageChannel(): string {
    return `${this.#prefix}:usage`;
  }

  /** The log of removals, and also the channel that says when there is a new one. */
  get #removals(): string {
    return `${this.#prefix}:removals`;
  }

  #channel(roomId: string): string {
    return `${this.#prefix}:{${roomId}}`;
  }

  /** The braces keep a room's keys together in a Redis Cluster. A room id cannot contain any. */
  #keys(roomId: string): [string, string, string] {
    const room = this.#channel(roomId);
    return [room, `${room}:events`, `${room}:queue`];
  }
}
