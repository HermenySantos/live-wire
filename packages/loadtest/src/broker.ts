import { readFile } from "node:fs/promises";
import { z } from "zod";
import { NatsProcess } from "../../nats/test/nats-process.ts";
import { RedisProcess } from "../../redis/test/redis-process.ts";

/** What servers can share their rooms through. `nats` keeps them on disk, as by default. */
export const brokerKindSchema = z.enum(["redis", "nats", "nats-memory"]);
export type BrokerKind = z.infer<typeof brokerKindSchema>;

/** A Redis or NATS that is started for one test. */
export interface Broker {
  readonly kind: BrokerKind;
  readonly url: string;
  /** CPU time used so far, in ms. NaN where it cannot be measured. */
  cpuMs(): Promise<number>;
  /** Memory in use, in bytes. NaN where it cannot be measured. */
  rssBytes(): Promise<number>;
  remove(): Promise<void>;
}

export async function startBroker(kind: BrokerKind): Promise<Broker> {
  const process = await (kind === "redis" ? RedisProcess : NatsProcess).start();
  return {
    kind,
    url: process.url,
    cpuMs: async () => {
      // After the name, which may contain spaces. utime and stime count in 1/100 s.
      const fields = (await readProc(process.pid, "stat")).split(") ")[1]?.split(" ") ?? [];
      return (Number(fields[11]) + Number(fields[12])) * 10;
    },
    rssBytes: async () =>
      Number(/^VmRSS:\s+(\d+)/m.exec(await readProc(process.pid, "status"))?.[1]) * 1024,
    remove: () => process.remove(),
  };
}

/** Linux tells this about any process, whatever it is. Empty elsewhere. */
const readProc = (pid: number | undefined, file: string) =>
  readFile(`/proc/${pid}/${file}`, "utf8").catch(() => "");
