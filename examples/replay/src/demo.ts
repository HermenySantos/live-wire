import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { createLiveWireServer } from "@live-wire/server";
import { WebSocket } from "ws";
import { z } from "zod";

// A client connects, drops, misses events and rejoins with `sinceSeq`. First the missed
// events fit in the replay buffer and are replayed in order. Then the client is away
// for longer than the buffer covers and gets told to resync instead. Last, a client loses
// its connection and does all of this on its own.

const events = defineEvents({ score: z.object({ home: z.number(), away: z.number() }) });
type Events = typeof events.schemas;
const ROOM = "match:final";
const BUFFER = 5;

const server = await createLiveWireServer({
  events,
  port: 0,
  replayBufferSize: BUFFER,
  onRejoin: (report) => console.log(`  server onRejoin: ${JSON.stringify(report)}`),
});
const url = `ws://127.0.0.1:${server.port}`;
console.log(`server on ${url}, replay buffer of ${BUFFER} events\n`);

let home = 0;
function goal(): void {
  home += 1;
  server.broadcast(ROOM, "score", { home, away: 0 });
}

async function connect(name: string): Promise<LiveWireClient<Events>> {
  const client = createLiveWireClient({ url, events, WebSocket });
  await client.ready;
  client.on("score", (score, { seq }) => console.log(`  ${name} got seq ${seq}:`, score));
  client.onResync(({ seq }) =>
    console.log(`  ${name} must resync from a snapshot; live events continue after seq ${seq}`),
  );
  return client;
}

/** Let in-flight frames arrive before the next step prints. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

/** Wait until the server has seen the dropped socket close. */
async function gone(): Promise<void> {
  while (server.roomSize(ROOM) > 0) await settle();
}

async function dropAndRejoin(missedEvents: number): Promise<void> {
  const before = await connect("fan");
  await before.join(ROOM);
  goal();
  await settle();
  // What an app would save, for example across a page reload.
  const lastSeq = before.lastSeq(ROOM);
  const epoch = before.epoch(ROOM);
  before.close();
  await gone();
  console.log(`  fan drops at seq ${lastSeq}; ${missedEvents} goals happen while away`);
  for (let i = 0; i < missedEvents; i++) goal();

  const after = await connect("fan");
  console.log(`  fan rejoins with sinceSeq ${lastSeq}`);
  await after.join(ROOM, { sinceSeq: lastSeq, ...(epoch ? { epoch } : {}) });
  goal();
  await settle();
  after.close();
  await gone();
}

console.log(`1. Short drop: 3 missed events fit in the buffer, so they are replayed in order`);
await dropAndRejoin(3);

console.log(`\n2. Long drop: 8 missed events, more than the buffer holds`);
await dropAndRejoin(8);

console.log(`\n3. Automatic: the connection is cut; the same client reconnects and catches up`);
let cut = () => {};
class CuttableSocket extends WebSocket {
  constructor(url: string) {
    super(url);
    // Destroys the TCP socket with no close handshake, like a network failure.
    cut = () => this.terminate();
  }
}
const fan = createLiveWireClient({ url, events, WebSocket: CuttableSocket });
fan.on("score", (score, { seq }) => console.log(`  fan got seq ${seq}:`, score));
const offline = new Promise<void>((resolve) => {
  fan.onStatus((status) => {
    console.log(`  fan status: ${JSON.stringify(status)}`);
    if (status.state === "reconnecting") resolve();
  });
});
await fan.join(ROOM);
goal();
await settle();
cut();
await offline;
console.log(`  3 goals happen while the fan is offline`);
for (let i = 0; i < 3; i++) goal();
while (fan.status.state !== "open") await settle();
goal();
await settle();
fan.close();

await server.close();
