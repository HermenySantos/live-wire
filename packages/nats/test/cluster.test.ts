import { afterEach, describe, expect, it } from "vitest";
import { cluster } from "../../server/test/cluster.ts";
import { natsAdapter } from "../src/index.ts";
import { NatsProcess, skipNats } from "./nats-process.ts";

describe.skipIf(skipNats)("a NATS cluster", { timeout: 40_000 }, () => {
  let nodes: NatsProcess[] = [];
  const { start, join, stop } = cluster(() =>
    natsAdapter({ servers: nodes.map(({ url }) => url), replicas: 3 }),
  );

  afterEach(async () => {
    await stop();
    await Promise.all(nodes.map((node) => node.remove()));
  });

  it("keeps a room going, in order and in the same epoch, when its leader crashes", async () => {
    nodes = await NatsProcess.startCluster(3);
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(b);
    const sent: string[] = [];
    let n = 0;
    const send = async () => {
      n += 1;
      const seq = await a.broadcast("r", "chat", String(n));
      sent.push(`${seq}:${n}`);
    };
    for (let i = 0; i < 20; i++) await send();
    const stream = `live-wire_events_r_${ann.client.epoch("r")}`;
    const leader = await nodes[0]?.leaderOf(stream);
    await nodes.find((_, i) => leader === `n${i}`)?.crash();
    // Events are refused until the others have elected a new leader.
    await expect.poll(() => send().then(() => "ok", String), { timeout: 30_000 }).toBe("ok");
    for (let i = 0; i < 20; i++) await send();

    await expect.poll(() => ann.heard.at(-1), { timeout: 5000 }).toBe(sent.at(-1));
    // A refused event may still have happened, but one that was accepted is never lost.
    expect(ann.heard.filter((line) => sent.includes(line))).toEqual(sent);
    const seqs = ann.heard.map((line) => Number.parseInt(line, 10));
    expect(seqs).toEqual(seqs.map((_, i) => i + 1));
    expect(ann.resyncs).toEqual([]);
  });
});
