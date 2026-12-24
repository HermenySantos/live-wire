import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import { createLiveWireServer } from "@live-wire/server";
import { build } from "esbuild";
import { LIVE_PATH, QA_ROOM, qaEvents } from "./schema.ts";

const PAGE = `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Live Q&amp;A</title>
    <link rel="stylesheet" href="/page.css">
  </head>
  <body>
    <div id="root"></div>
    <script type="module" src="/page.js"></script>
  </body>
</html>`;

/** Bundle the page in memory, so the example needs no build step and no second server. */
async function bundlePage(): Promise<Map<string, { type: string; body: string | Uint8Array }>> {
  const { outputFiles } = await build({
    entryPoints: [fileURLToPath(new URL("page.tsx", import.meta.url))],
    bundle: true,
    write: false,
    outdir: "/",
    format: "esm",
    jsx: "automatic",
    minify: true,
    define: { "process.env.NODE_ENV": '"production"' },
  });
  const files = new Map<string, { type: string; body: string | Uint8Array }>();
  files.set("/", { type: "text/html; charset=utf-8", body: PAGE });
  for (const { path, contents } of outputFiles) {
    const isCss = path.endsWith(".css");
    files.set(isCss ? "/page.css" : "/page.js", {
      type: isCss ? "text/css" : "text/javascript",
      body: contents,
    });
  }
  return files;
}

export interface QaServer {
  readonly port: number;
  /** Whoever opens the page with `?host=<hostKey>` is the host. */
  readonly hostKey: string;
  close(): Promise<void>;
}

/** Serves the page and its live events on one port. */
export async function startQaServer(port = 0): Promise<QaServer> {
  // Stands in for a real login. An app would look at a session cookie in `request` instead.
  const hostKey = randomUUID();
  const isHost = (request: IncomingMessage) =>
    new URL(request.url ?? "/", "http://localhost").searchParams.get("host") === hostKey;

  const files = await bundlePage();
  const http = createServer((request, response) => {
    const file = files.get(new URL(request.url ?? "/", "http://localhost").pathname);
    if (!file) {
      response.writeHead(404).end();
      return;
    }
    response.writeHead(200, { "content-type": file.type }).end(file.body);
  });
  http.listen(port);
  await once(http, "listening");

  const live = await createLiveWireServer({
    events: qaEvents,
    server: http,
    path: LIVE_PATH,
    // Questions live in the room's replay buffer, so keep it while nobody is looking.
    roomGraceMs: 60 * 60 * 1000,
    onJoin: ({ request, roomId }) => {
      if (roomId !== QA_ROOM) return false;
      return isHost(request) ? "moderator" : true;
    },
    // Everyone gets a few questions, so that nobody can fill the host's queue. An app with a login
    // would also set `limitBy`, to count per user and not per connection.
    maxEmitsPerMinute: { question: 5 },
    // Anyone may ask. Only the host may say that a question is answered.
    onEmit: ({ request, type }) => type === "question" || isHost(request),
  });

  return {
    port: (http.address() as AddressInfo).port,
    hostKey,
    async close() {
      await live.close();
      http.closeAllConnections();
      http.close();
      await once(http, "close");
    },
  };
}
