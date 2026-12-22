import { defineEvents, PROTOCOL_VERSION } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import { createLiveWireServer, type LiveWireServer, type RejoinReport } from "../src/index.ts";

const events = defineEvents({ tick: z.object({ n: z.number().int() }) });
type Events = typeof events.schemas;

// Raw sockets, not the client: these tests pin down the server's side of the wire.
interface RawMember {
  readonly socket: WebSocket;
  readonly frames: unknown[];
}

describe("replay on rejoin", () => {
  let server: LiveWireServer<Events>;
  const sockets: WebSocket[] = [];

  async function start(
    options: {
      replayBufferSize?: number;
      roomGraceMs?: number;
      onRejoin?: (report: RejoinReport) => void;
      now?: () => number;
    } = {},
  ) {
    server = await createLiveWireServer({ events, port: 0, host: "127.0.0.1", ...options });
  }

  /** Join `roomId` and resolve once the `joined` frame has arrived. */
  async function join(roomId: string, sinceSeq?: number, epoch?: string): Promise<RawMember> {
    const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
    sockets.push(socket);
    const frames: unknown[] = [];
    socket.on("message", (data) => frames.push(JSON.parse(data.toString())));
    await new Promise((resolve) => socket.once("open", resolve));
    // JSON.stringify leaves out the fields that are undefined.
    socket.send(JSON.stringify({ v: PROTOCOL_VERSION, kind: "join", roomId, sinceSeq, epoch }));
    await expect.poll(() => frames.length).toBeGreaterThan(0);
    return { socket, frames };
  }

  function epochOf(member: RawMember): string {
    return z.object({ epoch: z.string() }).parse(member.frames[0]).epoch;
  }

  function tick(count: number): void {
    for (let i = 0; i < count; i++) server.broadcast("stage", "tick", { n: i });
  }

  async function leaveAll(): Promise<void> {
    for (const socket of sockets) socket.close();
    await expect.poll(() => server.roomSize("stage")).toBe(0);
  }

  afterEach(async () => {
    for (const socket of sockets.splice(0)) socket.close();
    await server.close();
  });

  it("replays missed events in seq order, then streams live ones", async () => {
    await start();
    await join("stage"); // keeps the room alive and sequencing
    tick(5);

    const rejoined = await join("stage", 2);
    tick(1);

    await expect.poll(() => rejoined.frames.length).toBe(5);
    expect(rejoined.frames).toMatchObject([
      { kind: "joined", seq: 5 },
      { kind: "event", seq: 3 },
      { kind: "event", seq: 4 },
      { kind: "event", seq: 5 },
      { kind: "event", seq: 6 },
    ]);
  });

  it("sends nothing extra to a client that is already caught up", async () => {
    await start();
    await join("stage");
    tick(2);

    const rejoined = await join("stage", 2);
    tick(1);

    await expect.poll(() => rejoined.frames.length).toBe(2);
    expect(rejoined.frames).toMatchObject([
      { kind: "joined", seq: 2 },
      { kind: "event", seq: 3 },
    ]);
  });

  it("answers replay_unavailable with no partial replay once the window has moved on", async () => {
    await start({ replayBufferSize: 3 });
    await join("stage");
    tick(10);

    const rejoined = await join("stage", 2);
    tick(1);

    await expect.poll(() => rejoined.frames.length).toBe(3);
    expect(rejoined.frames).toMatchObject([
      { kind: "joined", seq: 10 },
      { kind: "error", code: "replay_unavailable", roomId: "stage" },
      { kind: "event", seq: 11 },
    ]);
  });

  it("answers replay_unavailable when sinceSeq is ahead of the room", async () => {
    await start();
    await join("stage");
    tick(2);

    const rejoined = await join("stage", 99);

    await expect.poll(() => rejoined.frames.length).toBe(2);
    expect(rejoined.frames).toMatchObject([
      { kind: "joined", seq: 2 },
      { kind: "error", code: "replay_unavailable" },
    ]);
  });

  it("keeps an emptied room's seq through the grace period, then forgets it", async () => {
    await start({ roomGraceMs: 100 });
    await join("stage");
    tick(2);
    await leaveAll();

    const within = await join("stage", 2);
    expect(within.frames).toMatchObject([{ kind: "joined", seq: 2 }]);
    await leaveAll();

    await new Promise((resolve) => setTimeout(resolve, 150));
    const after = await join("stage", 2);
    await expect.poll(() => after.frames.length).toBe(2);
    expect(after.frames).toMatchObject([
      { kind: "joined", seq: 0 },
      { kind: "error", code: "replay_unavailable" },
    ]);
  });

  it("keeps one epoch per room for as long as the room keeps its seq", async () => {
    await start({ roomGraceMs: 100 });
    const first = epochOf(await join("stage"));
    expect(epochOf(await join("stage"))).toBe(first);
    expect(epochOf(await join("backstage"))).not.toBe(first);
    await leaveAll();

    expect(epochOf(await join("stage"))).toBe(first);
    await leaveAll();
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect(epochOf(await join("stage"))).not.toBe(first);
  });

  it("refuses to replay across epochs even when the seq fits, and reports why", async () => {
    const reports: RejoinReport[] = [];
    await start({ onRejoin: (report) => reports.push(report) });
    const epoch = epochOf(await join("stage"));
    tick(5);

    const same = await join("stage", 3, epoch);
    await expect.poll(() => same.frames.length).toBe(3);
    expect(same.frames).toMatchObject([{ kind: "joined" }, { seq: 4 }, { seq: 5 }]);

    // 3 can be replayed from and 5 looks caught up, but neither seq is from this room.
    for (const sinceSeq of [3, 5]) {
      const stale = await join("stage", sinceSeq, "from-before-the-restart");
      await expect.poll(() => stale.frames.length).toBe(2);
      expect(stale.frames).toMatchObject([
        { kind: "joined", seq: 5, epoch },
        { kind: "error", code: "replay_unavailable", roomId: "stage" },
      ]);
    }
    expect(reports).toMatchObject([
      { epochChanged: false, outcome: "replayed" },
      { epochChanged: true, outcome: "unavailable", replayed: 0 },
      { epochChanged: true, outcome: "unavailable", replayed: 0 },
    ]);
  });

  it("reports every rejoin gap through onRejoin", async () => {
    const reports: RejoinReport[] = [];
    let time = 0;
    const onRejoin = (report: RejoinReport) => reports.push(report);
    await start({ replayBufferSize: 3, onRejoin, now: () => time });
    await join("stage"); // a plain join is not a rejoin and is not reported
    for (time = 1000; time <= 5000; time += 1000) tick(1); // seq 5 is issued at 5000
    time = 9000;

    await join("stage", 3);
    await join("stage", 1);
    await join("stage", 5);

    await expect.poll(() => reports.length).toBe(3);
    const common = { roomId: "stage", roomSeq: 5, epochChanged: false, oldestSeq: 3 };
    expect(reports).toEqual([
      { ...common, sinceSeq: 3, missed: 2, missedForMs: 5000, outcome: "replayed", replayed: 2 },
      {
        ...common,
        sinceSeq: 1,
        missed: 4,
        missedForMs: undefined,
        outcome: "unavailable",
        replayed: 0,
      },
      {
        ...common,
        sinceSeq: 5,
        missed: 0,
        missedForMs: undefined,
        outcome: "replayed",
        replayed: 0,
      },
    ]);
  });
});
