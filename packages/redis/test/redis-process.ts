import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { createClient } from "@redis/client";

const isInstalled = spawnSync("redis-server", ["--version"]).status === 0;

/**
 * True on a machine without Redis, where these tests are reported as skipped. In CI a missing
 * Redis has to fail instead, or nobody would notice that they never ran.
 */
export const skipRedis = !isInstalled && !process.env.CI;

async function freePort(): Promise<number> {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  server.close();
  await once(server, "close");
  if (typeof address !== "object" || !address) throw new Error("no port");
  return address.port;
}

/** A real Redis of our own, so that a test can crash it. */
export class RedisProcess {
  readonly #port: number;
  readonly #dir: string;
  #child: ChildProcess | undefined;

  private constructor(port: number, dir: string) {
    this.#port = port;
    this.#dir = dir;
  }

  static async start(): Promise<RedisProcess> {
    const dir = await mkdtemp(join(tmpdir(), "live-wire-redis-"));
    const redis = new RedisProcess(await freePort(), dir);
    await redis.run();
    return redis;
  }

  get url(): string {
    return `redis://127.0.0.1:${this.#port}`;
  }

  get pid(): number | undefined {
    return this.#child?.pid;
  }

  /** Start it, or start it again on the same port. It loads what `SAVE` wrote, if anything. */
  async run(): Promise<void> {
    const options = ["--port", String(this.#port), "--bind", "127.0.0.1", "--dir", this.#dir];
    this.#child = spawn("redis-server", [...options, "--save", ""], { stdio: "ignore" });
    for (let i = 0; i < 100; i++) {
      try {
        if ((await this.command("PING")) === "PONG") return;
      } catch {
        await sleep(20);
      }
    }
    throw new Error("redis-server did not start");
  }

  async command(...args: string[]): Promise<unknown> {
    const client = createClient({ url: this.url, socket: { reconnectStrategy: false } });
    client.on("error", () => {});
    await client.connect();
    try {
      return await client.sendCommand(args);
    } finally {
      client.destroy();
    }
  }

  /** Stop answering, without closing any connection, until `thaw`. */
  async freeze(): Promise<void> {
    this.#child?.kill("SIGSTOP");
    // The signal reaches one thread after the other. Until then, some requests are still answered.
    await sleep(100);
  }

  thaw(): void {
    this.#child?.kill("SIGCONT");
  }

  /** End it like a crash: nothing is written to disk. */
  async crash(): Promise<void> {
    const child = this.#child;
    if (!child) return;
    this.#child = undefined;
    child.kill("SIGKILL");
    await once(child, "exit");
  }

  async remove(): Promise<void> {
    await this.crash();
    await rm(this.#dir, { recursive: true, force: true });
  }
}
