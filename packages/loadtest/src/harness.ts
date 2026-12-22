import { availableParallelism } from "node:os";
import type { z } from "zod";
import type { ClientMethods } from "./client-process.ts";
import { type Remote, start } from "./rpc.ts";
import type { ServerMethods } from "./server-process.ts";

/** Leave an option out to test the server's own default. */
export type ServerOptions = z.input<ServerMethods["start"]["input"]>;

export interface JoinPlan {
  readonly group: string;
  readonly clients: number;
  readonly rooms: number;
  /** Rooms are numbered. The group uses `rooms` of them, starting here. Defaults to 0. */
  readonly firstRoom?: number;
  /** The clients connect evenly spread over this time. Defaults to a second. */
  readonly overMs?: number;
}

/** One server process and several client processes. The server is always one started here. */
export class Harness {
  readonly server: Remote<ServerMethods>;
  readonly #crowd: Remote<ClientMethods>[];
  #url = "";

  private constructor(clientProcesses: number) {
    this.server = start<ServerMethods>(new URL("./server-process.ts", import.meta.url));
    this.#crowd = Array.from({ length: clientProcesses }, () =>
      start<ClientMethods>(new URL("./client-process.ts", import.meta.url)),
    );
  }

  /** Run a test against a new server, and stop every process afterwards. */
  static async run<T>(
    options: ServerOptions,
    test: (harness: Harness) => Promise<T>,
    // One core for the server, the rest for the clients.
    clientProcesses = Math.max(1, availableParallelism() - 1),
  ): Promise<T> {
    const harness = new Harness(clientProcesses);
    try {
      harness.#url = await harness.server.call("start", options);
      return await test(harness);
    } finally {
      await Promise.all([harness.server, ...harness.#crowd].map((process) => process.stop()));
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
        return process.call("join", { ...where, overMs, url: this.#url });
      }),
    );
    return sum(failed);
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

function sum(values: readonly number[]): number {
  return values.reduce((total, value) => total + value, 0);
}
