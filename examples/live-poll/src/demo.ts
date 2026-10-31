import { createLiveWireClient } from "@live-wire/client";
import { WebSocket } from "ws";
import { pollEvents, pollOptions } from "./schema.ts";
import { POLL_ROOM, startPollServer } from "./server.ts";

const VOTERS = 25;

const server = await startPollServer();
const url = `ws://127.0.0.1:${server.port}`;
console.log(`server on ${url}, ${VOTERS} voters joining ${POLL_ROOM}`);

const voters = await Promise.all(
  Array.from({ length: VOTERS }, async () => {
    const client = createLiveWireClient({ url, events: pollEvents, WebSocket });
    await client.join(POLL_ROOM);
    return client;
  }),
);

const done = new Promise<void>((resolve) => {
  voters[0]?.on("results", ({ counts, total }, { seq }) => {
    if (total === VOTERS) {
      console.log(`final results at seq ${seq}:`, counts);
      resolve();
    }
  });
});

for (const [i, voter] of voters.entries()) {
  // Typed: `option` must be "tabs" | "spaces". Try changing it to "both".
  voter.emit(POLL_ROOM, "vote", { option: pollOptions[i % 3 === 0 ? 1 : 0] ?? "tabs" });
}

await done;
for (const voter of voters) voter.close();
await server.close();
