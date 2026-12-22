import { CLOSE_SLOW_CONSUMER, type DeliveryPolicy } from "@live-wire/core";
import { describe, expect, it } from "vitest";
import { type DeliveryCounters, Outbox, type OutboxSocket } from "../src/outbox.ts";
import { ReplayBuffer } from "../src/replay-buffer.ts";

/** A socket whose network the test controls: nothing leaves the buffer until `drain`. */
class StuckSocket implements OutboxSocket {
  readonly OPEN = 1;
  readyState = 1;
  readonly sent: string[] = [];
  closedWith: number | undefined;
  #queue: Array<{ bytes: number; onWritten: () => void }> = [];

  get bufferedAmount(): number {
    return this.#queue.reduce((sum, { bytes }) => sum + bytes, 0);
  }
  send(frame: string, onWritten: () => void): void {
    this.sent.push(frame);
    this.#queue.push({ bytes: frame.length, onWritten });
  }
  close(code: number): void {
    this.readyState = 2;
    this.closedWith = code;
  }
  /** Let the oldest `count` frames out. */
  drain(count = this.#queue.length): void {
    for (const { onWritten } of this.#queue.splice(0, count)) onWritten();
  }
}

// Every frame is 100 bytes, so the outbox is full at 10 frames and drained at 5.
const HIGH_WATER_MARK = 1000;
const frameFor = (seq: number) => `event-${seq}`.padEnd(100, ".");

function setup() {
  const socket = new StuckSocket();
  const counters: DeliveryCounters = { dropped: 0, coalesced: 0, slowDisconnects: 0 };
  const outbox = new Outbox(socket, HIGH_WATER_MARK, counters);
  let seq = 0;
  return {
    socket,
    counters,
    outbox,
    /** Deliver the room's next event. */
    next(policy: DeliveryPolicy, type: string = policy, roomId = "r") {
      seq += 1;
      outbox.deliver({ roomId, seq, type, policy, frame: frameFor(seq) });
    },
    /** What was sent since the last call: event seqs, and other frames decoded. */
    take(): unknown[] {
      return socket.sent
        .splice(0)
        .map((frame) =>
          frame.startsWith("event-") ? Number.parseInt(frame.slice(6), 10) : JSON.parse(frame),
        );
    },
  };
}

function full() {
  const context = setup();
  for (let i = 0; i < 10; i++) context.next("must-deliver");
  context.take();
  return context;
}

const skipped = (fromSeq: number, toSeq: number) => ({
  v: 1,
  kind: "skipped",
  roomId: "r",
  fromSeq,
  toSeq,
});

describe("Outbox", () => {
  it("sends every event, whatever its policy, while the client keeps up", () => {
    const { socket, next, take } = setup();
    for (let i = 0; i < 20; i++) {
      next("must-deliver");
      next("latest-wins");
      next("drop");
      socket.drain();
    }
    expect(take()).toEqual(Array.from({ length: 60 }, (_, i) => i + 1));
  });

  it("disconnects a slow client on a must-deliver event and sends nothing more", () => {
    const { socket, counters, next, take } = full();
    next("must-deliver");
    next("must-deliver");
    next("drop");
    socket.drain();

    expect(socket.closedWith).toBe(CLOSE_SLOW_CONSUMER);
    expect(take()).toEqual([]);
    expect(counters).toEqual({ dropped: 0, coalesced: 0, slowDisconnects: 1 });
  });

  it("drops events for a slow client and names the range once it catches up", () => {
    const { socket, counters, next, take } = full();
    next("drop");
    next("drop");
    next("drop");
    expect(take()).toEqual([]);

    socket.drain();
    next("drop");
    expect(take()).toEqual([skipped(11, 13), 14]);
    expect(counters.dropped).toBe(3);
  });

  it("holds only the newest latest-wins event of each type, and sends them in seq order", () => {
    const { socket, counters, next, take } = full();
    next("latest-wins", "score"); // 11
    next("latest-wins", "cursor"); // 12
    next("drop"); // 13
    next("latest-wins", "score"); // 14
    next("drop"); // 15

    socket.drain();
    expect(take()).toEqual([skipped(11, 11), 12, skipped(13, 13), 14, skipped(15, 15)]);
    expect(counters).toEqual({ dropped: 2, coalesced: 1, slowDisconnects: 0 });
  });

  it("stays slow until the buffer is half empty", () => {
    const { socket, next, take } = full();
    next("latest-wins"); // 11
    socket.drain(4); // 6 of 10 left
    next("latest-wins"); // 12
    expect(take()).toEqual([]);
    socket.drain(1);
    expect(take()).toEqual([skipped(11, 11), 12]);
  });

  it("sends held events before a must-deliver event that fits", () => {
    const { socket, next, take } = full();
    next("latest-wins"); // 11
    next("drop"); // 12
    socket.drain(1); // below the high-water mark, still above the low one
    next("must-deliver"); // 13
    expect(take()).toEqual([11, skipped(12, 12), 13]);
    expect(socket.closedWith).toBeUndefined();
  });

  it("disconnects a client that sends requests but never reads the replies", () => {
    const { socket, outbox } = setup();
    for (let i = 0; i < 1000; i++) outbox.send({ v: 1, kind: "left", roomId: "r" });
    expect(socket.closedWith).toBe(CLOSE_SLOW_CONSUMER);
    expect(socket.bufferedAmount).toBeLessThan(HIGH_WATER_MARK + 100);
  });

  it("forgets held events for a room the client left", () => {
    const { socket, outbox, next, take } = full();
    next("latest-wins");
    outbox.reset("r");
    socket.drain();
    expect(take()).toEqual([]);
  });
});

describe("Outbox replay", () => {
  function room(capacity: number, count: number) {
    const replay = new ReplayBuffer(capacity);
    let seq = 0;
    const push = () => {
      seq += 1;
      replay.push(seq, frameFor(seq));
      return {
        roomId: "r",
        seq,
        type: "chat",
        policy: "must-deliver",
        frame: frameFor(seq),
      } as const;
    };
    for (let i = 0; i < count; i++) push();
    return { replay, push };
  }
  const range = (from: number, to: number) =>
    Array.from({ length: to - from + 1 }, (_, i) => from + i);

  it("sends a long replay in pieces and leaves headroom for live events", () => {
    const { socket, outbox, next, take } = setup();
    outbox.replay("r", room(100, 50).replay, 0);
    expect(socket.bufferedAmount).toBeLessThan(HIGH_WATER_MARK);
    next("must-deliver", "chat", "another-room");
    expect(socket.closedWith).toBeUndefined();

    take();
    for (let i = 0; i < 20; i++) socket.drain();
    expect(take().at(-1)).toBe(50);
  });

  it("puts live events after the replay, each exactly once", () => {
    const { socket, outbox, take } = setup();
    const { replay, push } = room(100, 30);
    outbox.replay("r", replay, 10);
    for (let i = 0; i < 5; i++) outbox.deliver(push());
    for (let i = 0; i < 20; i++) socket.drain();
    outbox.deliver(push());
    expect(take()).toEqual(range(11, 36));
  });

  it("disconnects a client that falls out of the buffer while catching up", () => {
    const { socket, outbox, take } = setup();
    const { replay, push } = room(20, 20);
    outbox.replay("r", replay, 0); // 6 frames fit, 14 wait
    for (let i = 0; i < 6; i++) outbox.deliver(push());
    expect(socket.closedWith).toBeUndefined();
    outbox.deliver(push()); // evicts seq 7, the next one to send
    expect(socket.closedWith).toBe(CLOSE_SLOW_CONSUMER);
    expect(take()).toEqual(range(1, 6));
  });

  it("does not add memory when a client asks for the same replay again and again", () => {
    const { socket, outbox } = setup();
    const { replay } = room(100, 100);
    for (let i = 0; i < 1000; i++) {
      outbox.reset("r");
      outbox.replay("r", replay, 0);
    }
    expect(socket.bufferedAmount).toBeLessThan(HIGH_WATER_MARK);
  });
});
