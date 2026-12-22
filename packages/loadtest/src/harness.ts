import { availableParallelism } from "node:os";
import type { z } from "zod";
import { RedisProcess } from "../../redis/test/redis-process.ts";
import type { ClientMethods } from "./client-process.ts";
import { type Remote, start } from "./rpc.ts";
import type { ServerMethods } from "./server-process.ts";

/** Leave an option out to test the server's own default. */
export type ServerOptions = Omit<z.input<ServerMethods["start"]["input"]>, "redisUrl">;

export interface HarnessOptions extends ServerOptions {
  /** Server processes. Defaults to 1. More than one always share their rooms through Redis. */
  readonly servers?: number;
  /** Use Redis with a single server too. */
  readonly redis?: boolean;
}

export type BroadcastPlan = Omit<z.input<ServerMethods["broadcast"]["input"]>, "share">;

export interface JoinPlan {
  readonly group: string;
  readonly clients: number;
  readonly rooms: number;
  /** Rooms are numbered. The group uses `rooms` of them, starting here. Defaults to 0. */
  readonly firstRoom?: number;
  /** The clients connect evenly spread over this time. Defaults to a second. */
  readonly overMs?: number;
}

/**
 * Server processes, client processes and a Redis if needed. Everything under test is started
 * here, never something that is already running.
 */
export class Harness {
  readonly servers: readonly Remote<ServerMethods>[];
  /** The first server, for tests that need only one. */
  readonly server: Remote<ServerMethods>;
  readonly redis: RedisProcess | undefined;
  readonly #crowd: Remote<ClientMethods>[];
  #urls: string[] = [];

  private constructor(servers: number, clientProcesses: number, redis?: RedisProcess) {
    const startServer = () => start<ServerMethods>(new URL("./server-process.ts", import.meta.url));
    this.server = startServer();
    this.servers = [this.server, ...Array.from({ length: servers - 1 }, startServer)];
    this.redis = redis;
    this.#crowd = Array.from({ length: clientProcesses }, () =>
      start<ClientMethods>(new URL("./client-process.ts", import.meta.url)),
    );
  }

  /** Run a test against a new server, and stop every process afterwards. */
  static async run<T>(
    { servers = 1, redis: useRedis = servers > 1, ...options }: HarnessOptions,
    test: (harness: Harness) => Promise<T>,
    // One core for each server, the rest for the clients.
    clientProcesses = Math.max(1, availableParallelism() - servers),
  ): Promise<T> {
    const redis = useRedis ? await RedisProcess.start() : undefined;
    const harness = new Harness(servers, clientProcesses, redis);
    try {
      const start = { ...options, ...(redis ? { redisUrl: redis.url } : {}) };
      harness.#urls = await Promise.all(
        harness.servers.map((server) => server.call("start", start)),
      );
      return await test(harness);
    } finally {
      await Promise.all([...harness.servers, ...harness.#crowd].map((process) => process.stop()));
      await redis?.remove();
    }
  }

  /** Resolves with how many clients failed to join. */
  async join({ group, clients, rooms, firstRoom = 0, overMs = 1000 }: JoinPlan): Promise<number> {
    const n = this.#crowd.length;
    const failed = await Promise.all(
      this.#crowd.map((process, i) => {
        // Clients are numbered across all processes, so that every room gets its equal share.
        const firstClient = Math.floor((clients * i) / n);
        const share = Math.floor((clients * (i + 1)) / n) - firstClient;
        const where = { group, firstClient, clients: share, firstRoom, rooms };
        return process.call("join", { ...where, overMs, urls: this.#urls });
      }),
    );
    return sum(failed);
  }

  /** Broadcast to every room at a steady rate, with the servers taking turns. */
  broadcast(plan: BroadcastPlan) {
    const of = this.servers.length;
    return Promise.all(
      this.servers.map((server, index) =>
        server.call("broadcast", { ...plan, share: { index, of } }),
      ),
    );
  }

  /** CPU time that Redis has used so far, in ms. 0 without Redis. */
  async redisCpuMs(): Promise<number> {
    const info = String((await this.redis?.command("INFO", "cpu")) ?? "");
    const used = [...info.matchAll(/^used_cpu_(?:sys|user):([\d.]+)/gm)];
    return sum(used.map(([, seconds]) => Number(seconds) * 1000));
  }

  async cut(group: string, ms: number): Promise<void> {
    await Promise.all(this.#crowd.map((process) => process.call("cut", { group, ms })));
  }

  async stall(group: string): Promise<void> {
    await Promise.all(this.#crowd.map((process) => process.call("stall", { group })));
  }

  /** A group's samples from every process, since the last call. */
  async take(group: string) {
    const parts = await Promise.all(this.#crowd.map((process) => process.call("take", { group })));
    return {
      latencies: parts.map((part) => part.latencies),
      openMs: parts.map((part) => part.openMs),
      joinMs: parts.map((part) => part.joinMs),
      returnMs: parts.map((part) => part.returnMs),
      catchUpMs: parts.map((part) => part.catchUpMs),
      resyncs: sum(parts.map((part) => part.resyncs)),
      drops: sum(parts.map((part) => part.drops)),
    };
  }

  /** How busy the busiest client process was since the last call, 0 to 1. */
  async clientsBusy(): Promise<number> {
    const usages = await Promise.all(this.#crowd.map((process) => process.call("usage", {})));
    return Math.max(...usages.map(({ busy }) => busy));
  }
}

export function sum(values: readonly number[]): number {
  return values.reduce((total, value) => total + value, 0);
}
