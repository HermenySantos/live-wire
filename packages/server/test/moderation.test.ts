import { createLiveWireClient, type LiveWireClient, type PendingEvent } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

const events = defineEvents(
  { question: z.object({ text: z.string().trim() }), cheer: z.object({ text: z.string() }) },
  { question: { moderated: true } },
);
type Events = typeof events.schemas;

describe("moderation", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];

  async function start(options: Partial<LiveWireServerOptions<Events>> = {}) {
    server = await createLiveWireServer({
      events,
      host: "127.0.0.1",
      onJoin: ({ request }) => (request.url?.endsWith("user=mod") ? "moderator" : true),
      ...options,
    });
  }

  function connect(user: string) {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}/?user=${user}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    clients.push(client);
    const errors: string[] = [];
    client.onError(({ code }) => errors.push(code));
    const decisions: string[] = [];
    client.onDecision(({ emitId, decision }) => decisions.push(`${emitId}:${decision}`));
    const heard: string[] = [];
    client.on("question", ({ text }, { seq }) => heard.push(`${seq}:${text}`));
    client.on("cheer", ({ text }, { seq }) => heard.push(`${seq}:${text}`));
    let queue: readonly PendingEvent<Events>[] = [];
    client.onPending(({ items }) => {
      queue = items;
    });
    const waiting = () => queue.map(({ data }) => data.text);
    /** The id of the event with this text. */
    const find = (text: string) => queue.find(({ data }) => data.text === text)?.id ?? "missing";
    return { client, errors, decisions, heard, waiting, find };
  }

  async function join(user: string, roomId = "r") {
    const connected = connect(user);
    await connected.client.join(roomId);
    return connected;
  }

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it("shows an event to moderators only, until one approves it", async () => {
    await start();
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: " why? " });
    ann.client.emit("r", "cheer", { text: "go" });
    await expect.poll(mod.waiting).toEqual(["why?"]);
    // The cheer was sent later but is not moderated. The question took no seq.
    await expect.poll(() => ann.heard).toEqual(["1:go"]);
    expect(mod.heard).toEqual(["1:go"]);
    expect(ann.waiting()).toEqual([]);

    mod.client.approve("r", mod.find("why?"));
    await expect.poll(() => ann.heard).toEqual(["1:go", "2:why?"]);
    await expect.poll(mod.waiting).toEqual([]);
  });

  it("puts events in the order they were approved, not sent", async () => {
    await start();
    const [ann, mod] = [await join("ann"), await join("mod")];
    for (const text of ["a", "b", "c"]) ann.client.emit("r", "question", { text });
    await expect.poll(mod.waiting).toEqual(["a", "b", "c"]);
    const ids = ["c", "a"].map(mod.find);
    for (const id of ids) mod.client.approve("r", id);
    await expect.poll(() => ann.heard).toEqual(["1:c", "2:a"]);
    await expect.poll(mod.waiting).toEqual(["b"]);
  });

  it("drops a rejected event without a trace in the room", async () => {
    await start();
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "spam" });
    await expect.poll(mod.waiting).toEqual(["spam"]);
    mod.client.reject("r", mod.find("spam"));
    await expect.poll(mod.waiting).toEqual([]);
    expect(await server.broadcast("r", "cheer", { text: "next" })).toBe(1);
    await expect.poll(() => ann.heard).toEqual(["1:next"]);
    expect(ann.errors).toEqual([]);
  });

  it("lets only one of two moderators decide, and tells both", async () => {
    await start();
    const [ann, one, two] = [await join("ann"), await join("mod"), await join("mod")];
    ann.client.emit("r", "question", { text: "why?" });
    await expect.poll(one.waiting).toEqual(["why?"]);
    await expect.poll(two.waiting).toEqual(["why?"]);
    const id = one.find("why?");
    one.client.approve("r", id);
    two.client.reject("r", id);
    await expect.poll(() => [...one.errors, ...two.errors]).toEqual(["not_pending"]);
    await expect.poll(one.waiting).toEqual([]);
    await expect.poll(two.waiting).toEqual([]);
  });

  it("refuses a decision from a member, another room's moderator or a stranger", async () => {
    await start({
      onJoin: ({ request, roomId }) =>
        request.url?.endsWith(`user=mod-${roomId}`) ? "moderator" : true,
    });
    const [mod, ann, other] = [await join("mod-r"), await join("ann"), await join("mod-q", "q")];
    ann.client.emit("r", "question", { text: "why?" });
    await expect.poll(mod.waiting).toEqual(["why?"]);
    const id = mod.find("why?");
    ann.client.approve("r", id);
    other.client.approve("r", id); // not in the room at all
    other.client.approve("q", id); // a moderator, but the event is in another room
    await expect.poll(() => ann.errors).toEqual(["moderate_forbidden"]);
    await expect.poll(() => other.errors).toEqual(["moderate_forbidden", "not_pending"]);
    expect(other.waiting()).toEqual([]);
    expect(mod.waiting()).toEqual(["why?"]);
    expect(ann.heard).toEqual([]);
  });

  it("asks onEmit first, so moderators see only what is allowed", async () => {
    await start({ onEmit: ({ data }) => data.text !== "spam" });
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "spam" });
    ann.client.emit("r", "question", { text: "why?" });
    await expect.poll(mod.waiting).toEqual(["why?"]);
    expect(ann.errors).toEqual(["emit_forbidden"]);
  });

  it("gives the queue to a moderator who joins later, and keeps it when the sender leaves", async () => {
    await start();
    const [ann, watcher] = [await join("ann"), await join("bob")];
    ann.client.emit("r", "question", { text: "a" });
    ann.client.emit("r", "question", { text: "b" });
    ann.client.close();
    await expect.poll(() => server.roomSize("r")).toBe(1);
    const mod = await join("mod");
    await expect.poll(mod.waiting).toEqual(["a", "b"]);
    mod.client.approve("r", mod.find("a"));
    await expect.poll(() => watcher.heard).toEqual(["1:a"]);
  });

  it("brings a moderator up to date after a reconnect", async () => {
    await start();
    const [ann, one, two] = [await join("ann"), await join("mod"), await join("mod")];
    ann.client.emit("r", "question", { text: "a" });
    ann.client.emit("r", "question", { text: "b" });
    await expect.poll(one.waiting).toEqual(["a", "b"]);
    await expect.poll(two.waiting).toEqual(["a", "b"]);
    // The server drops a connection that sends too large a frame.
    one.client.emit("r", "cheer", { text: "x".repeat(64 * 1024) });
    await expect.poll(() => one.errors).toEqual(["frame_too_large"]);
    two.client.reject("r", two.find("a"));
    await expect.poll(two.waiting).toEqual(["b"]);
    await expect.poll(one.waiting).toEqual(["b"]);
  });

  it("takes the role away when a rejoin no longer grants it", async () => {
    let verdict: true | "moderator" = "moderator";
    await start({ onJoin: () => verdict });
    const { client, errors, waiting, find } = await join("mod");
    client.emit("r", "question", { text: "why?" });
    await expect.poll(waiting).toEqual(["why?"]);
    const id = find("why?");
    verdict = true;
    await client.join("r");
    expect(client.isModerator("r")).toBe(false);
    expect(waiting()).toEqual([]);
    client.approve("r", id);
    await expect.poll(() => errors).toEqual(["moderate_forbidden"]);
  });

  it("takes the role away from a moderator who leaves the room", async () => {
    await start();
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "why?" });
    await expect.poll(mod.waiting).toEqual(["why?"]);
    const id = mod.find("why?");
    mod.client.leave("r");
    await expect.poll(mod.waiting).toEqual([]);
    mod.client.approve("r", id);
    await expect.poll(() => mod.errors).toEqual(["moderate_forbidden"]);
    expect(ann.heard).toEqual([]);
  });

  it("refuses new events while the queue is full", async () => {
    await start({ maxPendingPerRoom: 1 });
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "a" });
    ann.client.emit("r", "question", { text: "b" });
    await expect.poll(() => ann.errors).toEqual(["queue_full"]);
    await expect.poll(mod.waiting).toEqual(["a"]);
    mod.client.reject("r", mod.find("a"));
    await expect.poll(mod.waiting).toEqual([]);
    ann.client.emit("r", "question", { text: "c" });
    await expect.poll(mod.waiting).toEqual(["c"]);
  });

  it("delivers a queue far larger than the high-water mark without a disconnect", async () => {
    await start({ highWaterMarkBytes: 64 * 1024, maxEmitsPerSecond: 200 });
    const ann = await join("ann");
    const text = "x".repeat(10_000);
    for (let i = 0; i < 200; i++) ann.client.emit("r", "question", { text: `${i}${text}` });
    const mod = await join("mod");
    await expect.poll(() => mod.waiting().length, { timeout: 5000 }).toBe(200);
    expect(mod.waiting().map((item) => Number.parseInt(item, 10))).toEqual(
      Array.from({ length: 200 }, (_, i) => i),
    );
    expect(server.metrics().slowDisconnects).toBe(0);
  });

  it("reports every step for an audit log, with who sent it and who decided", async () => {
    const log: unknown[] = [];
    let time = 100;
    await start({
      now: () => time,
      onModeration: ({ submittedBy, ...record }) => {
        const decidedBy = "decidedBy" in record ? record.decidedBy.url : undefined;
        log.push({ ...record, submittedBy: submittedBy?.url, decidedBy });
      },
    });
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "a" });
    ann.client.emit("r", "question", { text: "b" });
    ann.client.emit("r", "cheer", { text: "not moderated" });
    await expect.poll(mod.waiting).toEqual(["a", "b"]);
    const [a, b] = ["a", "b"].map(mod.find);
    time = 200;
    mod.client.reject("r", a ?? "");
    mod.client.approve("r", b ?? "");
    await expect.poll(mod.waiting).toEqual([]);

    const about = (id: string | undefined, text: string) => ({
      roomId: "r",
      id,
      type: "question",
      data: { text },
      submittedBy: "/?user=ann",
    });
    const decided = { at: 200, decidedBy: "/?user=mod" };
    expect(log).toEqual([
      { ...about(a, "a"), action: "submitted", at: 100 },
      { ...about(b, "b"), action: "submitted", at: 100 },
      { ...about(a, "a"), ...decided, action: "rejected" },
      { ...about(b, "b"), ...decided, action: "approved", seq: 2 },
    ]);
  });

  it("carries on when the audit log fails, and reports the failure", async () => {
    const failures: unknown[] = [];
    const down = new Error("disk full");
    await start({
      onModeration: ({ action }) => {
        if (action === "submitted") throw down;
        return Promise.reject(down);
      },
      onHookError: (error) => failures.push(error),
    });
    const [ann, mod] = [await join("ann"), await join("mod")];
    ann.client.emit("r", "question", { text: "why?" });
    await expect.poll(mod.waiting).toEqual(["why?"]);
    mod.client.approve("r", mod.find("why?"));
    await expect.poll(() => ann.heard).toEqual(["1:why?"]);
    await expect.poll(() => failures).toEqual([down, down]);
  });

  it("tells the sender, and only the sender, what was decided about which emit", async () => {
    await start();
    const [ann, bob, mod] = [await join("ann"), await join("bob"), await join("mod")];
    const ids = ["a", "b"].map((text) => ann.client.emit("r", "question", { text }));
    const own = mod.client.emit("r", "question", { text: "mine" });
    await expect.poll(mod.waiting).toEqual(["a", "b", "mine"]);
    mod.client.reject("r", mod.find("a"));
    mod.client.approve("r", mod.find("b"));
    mod.client.approve("r", mod.find("mine"));
    await expect.poll(() => ann.decisions).toEqual([`${ids[0]}:rejected`, `${ids[1]}:approved`]);
    await expect.poll(() => mod.decisions).toEqual([`${own}:approved`]);
    expect(bob.decisions).toEqual([]);
  });

  it("does not tell a sender who has left the room or reconnected since", async () => {
    await start();
    const [ann, bob, mod] = [await join("ann"), await join("bob"), await join("mod")];
    ann.client.emit("r", "question", { text: "a" });
    bob.client.emit("r", "question", { text: "b" });
    await expect.poll(() => mod.waiting().length).toBe(2);
    ann.client.leave("r");
    await ann.client.join("r");
    // The server drops a connection that sends too large a frame, and the client comes back.
    bob.client.emit("r", "cheer", { text: "x".repeat(64 * 1024) });
    await expect.poll(() => bob.errors).toEqual(["frame_too_large"]);
    await expect.poll(() => bob.client.status.state).toBe("open");
    for (const text of ["a", "b"]) mod.client.approve("r", mod.find(text));
    await expect.poll(() => bob.heard.length).toBe(2);
    await expect.poll(() => ann.heard.length).toBe(2);
    expect([...ann.decisions, ...bob.decisions]).toEqual([]);
  });

  it("sends nothing new to a client that gives its emits no id, such as a 0.1 client", async () => {
    await start();
    const mod = await join("mod");
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}/?user=old`);
    const frames: unknown[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    await new Promise((resolve) => socket.once("open", resolve));
    const send = (message: object) =>
      socket.send(JSON.stringify({ v: 1, roomId: "r", ...message }));
    send({ kind: "join" });
    send({ kind: "emit", type: "question", data: { text: "a" } });
    await expect.poll(mod.waiting).toEqual(["a"]);
    mod.client.reject("r", mod.find("a"));
    await expect.poll(mod.waiting).toEqual([]);
    send({ kind: "emit", type: "question", data: {} });
    await expect.poll(() => frames.length).toBe(2);
    expect(frames).toMatchObject([{ kind: "joined" }, { code: "invalid_payload" }]);
    expect(frames[1]).not.toHaveProperty("emitId");
    socket.terminate();
  });

  it("names the emit in every refusal", async () => {
    await start({
      maxPendingPerRoom: 1,
      maxEmitsPerMinute: { question: 2 },
      onEmit: ({ type }) => type === "question",
    });
    const ann = await join("ann");
    const refusals: string[] = [];
    ann.client.onError(({ code, emitId }) => refusals.push(`${emitId}:${code}`));
    const ids = ["a", "b", "c"].map((text) => ann.client.emit("r", "question", { text }));
    const cheer = ann.client.emit("r", "cheer", { text: "go" });
    const outside = ann.client.emit("elsewhere", "cheer", { text: "go" });
    await expect
      .poll(() => refusals)
      .toEqual([
        `${ids[1]}:queue_full`,
        `${ids[2]}:rate_limited`,
        `${cheer}:emit_forbidden`,
        `${outside}:not_in_room`,
      ]);
  });

  it("lets the server broadcast a moderated event directly", async () => {
    await start();
    const ann = await join("ann");
    expect(await server.broadcast("r", "question", { text: "from the host" })).toBe(1);
    await expect.poll(() => ann.heard).toEqual(["1:from the host"]);
  });
});

it("does not start with moderated events and nobody to approve them", async () => {
  await expect(createLiveWireServer({ events })).rejects.toThrow(/onJoin/);
});
