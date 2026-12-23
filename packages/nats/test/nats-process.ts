import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { connect as connectSocket, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { jetstreamManager } from "@nats-io/jetstream";
import { connect, type NatsConnection } from "@nats-io/transport-node";

const isInstalled = spawnSync("nats-server", ["--version"]).status === 0;

/**
 * True on a machine without NATS, where these tests are reported as skipped. In CI a missing
 * NATS has to fail instead, or nobody would notice that they never ran.
 */
export const skipNats = !isInstalled && !process.env.CI;

const HOST = "127.0.0.1";

async function freePorts(count: number): Promise<number[]> {
  // All open at the same time, so that no port is given out twice.
  const servers = Array.from({ length: count }, () => createServer().listen(0, HOST));
  const ports: number[] = [];
  for (const server of servers) {
    if (!server.listening) await once(server, "listening");
    const address = server.address();
    if (typeof address !== "object" || !address) throw new Error("no port");
    ports.push(address.port);
  }
  for (const server of servers) server.close();
  return ports;
}

/** A real NATS server of our own, so that a test can crash it. */
export class NatsProcess {
  readonly #port: number;
  readonly #dir: string;
  readonly #options: readonly string[];
  #child: ChildProcess | undefined;

  private constructor(port: number, dir: string, options: readonly string[] = []) {
    this.#port = port;
    this.#dir = dir;
    this.#options = options;
  }

  static async start(): Promise<NatsProcess> {
    const [port = 0] = await freePorts(1);
    const nats = new NatsProcess(port, await mkdtemp(join(tmpdir(), "live-wire-nats-")));
    await nats.run();
    return nats;
  }

  /** Several servers that keep copies of each other's streams. */
  static async startCluster(size: number): Promise<NatsProcess[]> {
    const ports = await freePorts(size);
    const routePorts = await freePorts(size);
    const routes = routePorts.map((port) => `nats://${HOST}:${port}`).join(",");
    const nodes = await Promise.all(
      ports.map(async (port, i) => {
        const dir = await mkdtemp(join(tmpdir(), "live-wire-nats-"));
        const cluster = `nats://${HOST}:${routePorts[i]}`;
        const options = ["--name", `n${i}`, "--cluster_name", "test"];
        return new NatsProcess(port, dir, [...options, "--cluster", cluster, "--routes", routes]);
      }),
    );
    await Promise.all(nodes.map((node) => node.run()));
    return nodes;
  }

  get url(): string {
    return `nats://${HOST}:${this.#port}`;
  }

  get port(): number {
    return this.#port;
  }

  get pid(): number | undefined {
    return this.#child?.pid;
  }

  /** Start it, or start it again on the same port, with what is in its directory. */
  async run(): Promise<void> {
    const options = ["--port", String(this.#port), "--addr", HOST, "-js", "-sd", this.#dir];
    this.#child = spawn("nats-server", [...options, ...this.#options], { stdio: "ignore" });
    // JetStream is ready a little later than the port, and in a cluster after an election.
    for (let i = 0; i < 300; i++) {
      try {
        await this.use(async (connection) => (await jetstreamManager(connection)).getAccountInfo());
        return;
      } catch {
        await sleep(20);
      }
    }
    throw new Error("nats-server did not start");
  }

  async use<T>(action: (connection: NatsConnection) => Promise<T>): Promise<T> {
    const connection = await connect({ servers: this.url, reconnect: false, timeout: 1000 });
    try {
      return await action(connection);
    } finally {
      await connection.close();
    }
  }

  /** The names of all streams. */
  streams(): Promise<string[]> {
    return this.use(async (connection) => {
      const manager = await jetstreamManager(connection);
      const names: string[] = [];
      for await (const name of manager.streams.names()) names.push(name);
      return names;
    });
  }

  /** The name of the cluster node that leads a stream. */
  leaderOf(stream: string): Promise<string | undefined> {
    return this.use(async (connection) => {
      const manager = await jetstreamManager(connection);
      return (await manager.streams.info(stream)).cluster?.leader;
    });
  }

  async deleteStreams(): Promise<void> {
    const names = await this.streams();
    await this.use(async (connection) => {
      const manager = await jetstreamManager(connection);
      await Promise.all(names.map((name) => manager.streams.delete(name)));
    });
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

  async crash(): Promise<void> {
    const child = this.#child;
    if (!child) return;
    this.#child = undefined;
    child.kill("SIGKILL");
    await once(child, "exit");
  }

  /** Remember what is on disk. The returned function brings it back. Only while stopped. */
  async copy(): Promise<() => Promise<void>> {
    const copy = `${this.#dir}-copy`;
    await cp(this.#dir, copy, { recursive: true });
    return async () => {
      await this.wipe();
      await cp(copy, this.#dir, { recursive: true });
      await rm(copy, { recursive: true });
    };
  }

  /** Delete everything it has stored. Only while stopped. */
  async wipe(): Promise<void> {
    await rm(this.#dir, { recursive: true, force: true });
  }

  async remove(): Promise<void> {
    await this.crash();
    await this.wipe();
  }
}

/** A network between a live-wire server and NATS that a test can cut. */
export async function startProxy(port: number) {
  const sockets = new Set<Socket>();
  let isCut = false;
  const server = createServer((near) => {
    if (isCut) return near.destroy();
    const far = connectSocket(port, HOST);
    for (const [from, to] of [
      [near, far],
      [far, near],
    ] as const) {
      sockets.add(from);
      from.pipe(to);
      from.on("error", () => {});
      from.on("close", () => {
        sockets.delete(from);
        to.destroy();
      });
    }
  }).listen(0, HOST);
  await once(server, "listening");
  const address = server.address();
  if (typeof address !== "object" || !address) throw new Error("no port");
  const drop = () => {
    for (const socket of sockets) socket.destroy();
  };
  return {
    url: `nats://${HOST}:${address.port}`,
    /** Break the connections. New ones work. */
    drop,
    /** Break the connections and let nobody in until `heal`. */
    cut() {
      isCut = true;
      drop();
    },
    heal() {
      isCut = false;
    },
    close() {
      server.close();
      drop();
    },
  };
}
