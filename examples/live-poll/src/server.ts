import { createLiveWireClient } from "@live-wire/client";
import { createLiveWireServer, type LiveWireServer } from "@live-wire/server";
import { WebSocket } from "ws";
import { type PollEvents, pollEvents, pollOptions } from "./schema.ts";

export const POLL_ROOM = "poll:tabs-vs-spaces";

/**
 * A tiny poll server. Clients emit `vote`; the server keeps the tally and
 * broadcasts `results` after every vote. Everything is typed from schema.ts.
 */
export async function startPollServer(port = 0): Promise<LiveWireServer<PollEvents>> {
  const counts = Object.fromEntries(pollOptions.map((option) => [option, 0])) as Record<
    (typeof pollOptions)[number],
    number
  >;

  const server = await createLiveWireServer({
    events: pollEvents,
    port,
    // Only this server announces results. Without this, any voter could send fake ones.
    onEmit: ({ type }) => type === "vote",
  });

  // Tally by listening as an ordinary client on the same room. `onEmit` is not the place for
  // it: it decides whether a vote may happen, before the vote has a place in the room's order.
  const tally = createLiveWireClient({
    url: `ws://127.0.0.1:${server.port}`,
    events: pollEvents,
    WebSocket,
  });
  await tally.join(POLL_ROOM);
  tally.on("vote", ({ option }) => {
    counts[option] += 1;
    const total = Object.values(counts).reduce((sum, n) => sum + n, 0);
    server.broadcast(POLL_ROOM, "results", { counts: { ...counts }, total });
  });

  return {
    ...server,
    async close() {
      tally.close();
      await server.close();
    },
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.LIVE_WIRE_PORT ?? 8787);
  const server = await startPollServer(port);
  console.log(`live-poll listening on ws://localhost:${server.port} (room ${POLL_ROOM})`);
}
