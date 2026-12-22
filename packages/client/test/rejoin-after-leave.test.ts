import { defineEvents } from "@live-wire/core";
import { describe, expect, it, vi } from "vitest";
import { z } from "zod";
import { createLiveWireClient } from "../src/index.ts";
import { FakeSocket } from "./fake-socket.ts";

const events = defineEvents({ chat: z.object({ text: z.string() }) });

const frame = (kind: string, fields: object = {}) => ({ v: 1, kind, roomId: "r", ...fields });
const joined = (seq: number) => frame("joined", { seq, epoch: "e" });
const chat = (seq: number) => frame("event", { seq, ts: 0, type: "chat", data: { text: "hi" } });

function setup() {
  const client = createLiveWireClient({ url: "ws://test", events, WebSocket: FakeSocket });
  const socket = FakeSocket.last as FakeSocket;
  socket.open();
  const seqs: number[] = [];
  client.on("chat", (_, { seq }) => seqs.push(seq));
  return { client, socket, seqs };
}

/** What a user does who opens another room and comes straight back. */
describe("joining a room again before the server has confirmed leaving it", () => {
  it("replays from the new sinceSeq", async () => {
    const { client, socket, seqs } = setup();
    void client.join("r", { sinceSeq: 0 });
    socket.receive(joined(2));
    socket.receive(chat(1));
    socket.receive(chat(2));
    client.leave("r");
    seqs.length = 0;
    const again = client.join("r", { sinceSeq: 0 });
    expect(JSON.parse(socket.sent.at(-1) ?? "")).toEqual(frame("join", { sinceSeq: 0 }));

    socket.receive(chat(3)); // sent before the server saw the leave
    socket.receive(frame("left"));
    socket.receive(joined(3));
    for (const seq of [1, 2, 3, 4]) socket.receive(chat(seq));

    await expect(again).resolves.toEqual({ seq: 3 });
    expect(seqs).toEqual([1, 2, 3, 4]);
  });

  it("answers both joins when the first was not confirmed either", async () => {
    const { client, socket, seqs } = setup();
    const first = client.join("r", { sinceSeq: 0 });
    client.leave("r");
    const second = client.join("r", { sinceSeq: 0 });
    socket.receive(joined(1));
    socket.receive(chat(1));
    socket.receive(frame("left"));
    socket.receive(joined(1));
    socket.receive(chat(1));
    await expect(first).resolves.toEqual({ seq: 1 });
    await expect(second).resolves.toEqual({ seq: 1 });
    expect(seqs).toEqual([1]);
  });

  it("does not wait for a confirmation that was lost with the connection", async () => {
    vi.useFakeTimers();
    const { client, socket, seqs } = setup();
    void client.join("r");
    socket.receive(joined(5));
    client.leave("r");
    void client.join("r");
    socket.drop();
    await vi.advanceTimersByTimeAsync(1000);
    vi.useRealTimers();
    const next = FakeSocket.last as FakeSocket;
    expect(next).not.toBe(socket);
    next.open();
    next.receive(joined(6));
    next.receive(chat(7));
    expect(seqs).toEqual([7]);
    client.close();
  });
});
