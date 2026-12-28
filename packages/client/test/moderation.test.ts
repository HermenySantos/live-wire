import { defineEvents } from "@live-wire/core";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { createLiveWireClient } from "../src/index.ts";
import { FakeSocket } from "./fake-socket.ts";

const events = defineEvents(
  { question: z.object({ text: z.string() }) },
  { question: { moderated: true } },
);

function setup() {
  const client = createLiveWireClient({ url: "ws://test", events, WebSocket: FakeSocket });
  const socket = FakeSocket.last as FakeSocket;
  socket.open();
  /** The texts in the queue after each change. */
  const queues: string[][] = [];
  client.onPending(({ items }) => queues.push(items.map(({ data }) => data.text)));
  return { client, socket, queues };
}

const frame = (kind: string, fields: object = {}) => ({ v: 1, kind, roomId: "r", ...fields });
const joined = (fields: object = {}) => frame("joined", { seq: 0, epoch: "e", ...fields });
const pending = (id: string, text = id) =>
  frame("pending", { id, ts: 0, type: "question", data: { text } });

describe("moderating client", () => {
  it("keeps the queue up to date as events arrive and are resolved", () => {
    const { client, socket, queues } = setup();
    socket.receive(joined({ moderator: true }));
    expect(client.isModerator("r")).toBe(true);
    socket.receive(pending("a"));
    socket.receive(pending("b"));
    socket.receive(frame("resolved", { id: "a" }));
    socket.receive(frame("resolved", { id: "unknown" }));
    expect(queues).toEqual([[], ["a"], ["a", "b"], ["b"]]);
  });

  it("starts the queue over on a rejoin, so events decided meanwhile are gone", () => {
    const { socket, queues } = setup();
    socket.receive(joined({ moderator: true }));
    socket.receive(pending("a"));
    socket.receive(pending("b"));
    queues.length = 0;
    socket.receive(joined({ moderator: true }));
    socket.receive(pending("b"));
    expect(queues).toEqual([[], ["b"]]);
  });

  it.each([
    { how: "a rejoin without the role", answer: joined() },
    { how: "leaving", answer: frame("left") },
    {
      how: "a refused rejoin",
      answer: frame("error", { code: "join_forbidden", message: "Not allowed" }),
    },
  ])("empties the queue after $how", ({ answer }) => {
    const { client, socket, queues } = setup();
    socket.receive(joined({ moderator: true }));
    socket.receive(pending("a"));
    socket.receive(answer);
    expect(queues.at(-1)).toEqual([]);
    expect(client.isModerator("r")).toBe(false);
  });

  it("does not call onPending for an ordinary member", () => {
    const { client, socket, queues } = setup();
    socket.receive(joined());
    expect(client.isModerator("r")).toBe(false);
    expect(queues).toEqual([]);
  });

  it("gives the current queue on request, as the same array until it changes", () => {
    const { client, socket } = setup();
    expect(client.pending("r")).toBeUndefined();
    socket.receive(joined({ moderator: true }));
    expect(client.pending("r")).toEqual([]);
    socket.receive(pending("a"));
    const before = client.pending("r");
    expect(before?.map(({ id }) => id)).toEqual(["a"]);
    socket.receive(frame("resolved", { id: "unknown" }));
    expect(client.pending("r")).toBe(before);
    socket.receive(pending("b"));
    expect(before).toHaveLength(1);
    expect(client.pending("r")).toHaveLength(2);
    socket.receive(joined());
    expect(client.pending("r")).toBeUndefined();
  });

  it("sends decisions, and removes the event only when the server says so", () => {
    const { client, socket, queues } = setup();
    socket.receive(joined({ moderator: true }));
    socket.receive(pending("a"));
    client.approve("r", "a");
    client.reject("r", "b");
    expect(socket.sent.map((sent) => JSON.parse(sent))).toEqual([
      frame("moderate", { id: "a", decision: "approve" }),
      frame("moderate", { id: "b", decision: "reject" }),
    ]);
    expect(queues.at(-1)).toEqual(["a"]);
  });

  it("tells the app which of its emits a decision or an error is about", () => {
    const { client, socket } = setup();
    socket.receive(joined());
    const decisions: unknown[] = [];
    const errors: unknown[] = [];
    const stop = client.onDecision((decision) => decisions.push(decision));
    client.onError(({ code, emitId }) => errors.push({ code, emitId }));
    const ids = ["a", "b", "c"].map((text) => client.emit("r", "question", { text }));
    expect(new Set(ids).size).toBe(3);

    socket.receive(frame("decided", { emitId: ids[1], decision: "rejected" }));
    socket.receive(frame("error", { code: "queue_full", message: "full", emitId: ids[2] }));
    socket.receive(frame("error", { code: "not_in_room", message: "from a 0.1 server" }));
    stop();
    socket.receive(frame("decided", { emitId: ids[0], decision: "approved" }));
    expect(decisions).toEqual([{ roomId: "r", emitId: ids[1], decision: "rejected" }]);
    expect(errors).toEqual([
      { code: "queue_full", emitId: ids[2] },
      { code: "not_in_room", emitId: undefined },
    ]);
  });

  it("refuses a decision that is invalid or made offline", () => {
    const { client, socket } = setup();
    expect(() => client.approve("no spaces", "a")).toThrow(TypeError);
    expect(() => client.reject("r", "")).toThrow(TypeError);
    socket.drop();
    expect(() => client.approve("r", "a")).toThrow(/not connected/);
    client.close();
  });
});
