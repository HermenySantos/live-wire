import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { LIVE_PATH, QA_ROOM, type QaEvents, qaEvents } from "../src/schema.ts";
import { type QaServer, startQaServer } from "../src/server.ts";

let server: QaServer;
let clients: LiveWireClient<QaEvents>[];

beforeEach(async () => {
  clients = [];
  server = await startQaServer();
});
afterEach(async () => {
  for (const client of clients) client.close();
  await server.close();
});

async function visit(query = "") {
  const url = `ws://127.0.0.1:${server.port}${LIVE_PATH}${query}`;
  const client = createLiveWireClient({ url, events: qaEvents, WebSocket });
  clients.push(client);
  const questions: string[] = [];
  const errors: string[] = [];
  client.on("question", ({ text }) => questions.push(text));
  client.onError(({ code }) => errors.push(code));
  await client.join(QA_ROOM, { sinceSeq: 0 });
  return { client, questions, errors };
}

it("serves the page and its bundle", async () => {
  const get = (path: string) => fetch(`http://127.0.0.1:${server.port}${path}`);
  expect(await (await get("/?host=x")).text()).toContain('src="/page.js"');
  expect((await get("/page.js")).headers.get("content-type")).toBe("text/javascript");
  expect((await get("/page.css")).status).toBe(200);
  expect((await get("/other")).status).toBe(404);
});

it("shows a question to everyone once the host approves it, also to late visitors", async () => {
  const host = await visit(`?host=${server.hostKey}`);
  const guest = await visit();
  guest.client.emit(QA_ROOM, "question", { text: "Why Zod?" });
  await vi.waitFor(() => expect(host.client.pending(QA_ROOM)).toHaveLength(1));
  expect(guest.questions).toEqual([]);

  host.client.approve(QA_ROOM, host.client.pending(QA_ROOM)?.[0]?.id ?? "");
  await vi.waitFor(() => expect(guest.questions).toEqual(["Why Zod?"]));
  const late = await visit();
  await vi.waitFor(() => expect(late.questions).toEqual(["Why Zod?"]));
});

it("does not let a guest act as the host", async () => {
  const guest = await visit("?host=guess");
  expect(guest.client.isModerator(QA_ROOM)).toBe(false);
  guest.client.emit(QA_ROOM, "answered", { question: 1 });
  await vi.waitFor(() => expect(guest.errors).toEqual(["emit_forbidden"]));
});
