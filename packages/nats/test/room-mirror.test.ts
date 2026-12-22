import { describe, expect, it } from "vitest";
import { record, say, submission } from "../../server/test/adapter-contract.ts";
import type { EventChange, QueueChange } from "../src/messages.ts";
import { type Position, RoomMirror, type Snapshot } from "../src/room-mirror.ts";

const event = (rev: number, item?: string): EventChange => ({
  log: "events",
  rev,
  event: say(rev),
  item,
});
const queued = (
  rev: number,
  id: string,
  status: QueueChange["status"] = "pending",
): QueueChange => ({
  log: "queue",
  rev,
  id,
  status,
  event: status === "closed" ? undefined : say(id),
});
const snapshot = (seqs: number[], rest: Partial<Snapshot> = {}): Snapshot => ({
  epoch: "e1",
  seq: seqs.at(-1) ?? 0,
  events: seqs.map((seq) => event(seq)),
  queueRev: 0,
  queue: undefined,
  ...rest,
});

// Races that a real NATS produces only now and then. Here the test answers each read itself.
function setup() {
  const { heard, listener } = record();
  const reads: { have: Position; answer(snapshot: Snapshot): void; fail(e: Error): void }[] = [];
  const errors: unknown[] = [];
  const read = (have: Position) =>
    new Promise<Snapshot>((answer, fail) => reads.push({ have, answer, fail }));
  const mirror = new RoomMirror("r", 3, listener, read, (error) => errors.push(error));
  /** Answer the only read in flight, and let the mirror work through it. */
  const answer = async (reply: Snapshot | Error) => {
    expect(reads).toHaveLength(1);
    const request = reads.shift();
    if (reply instanceof Error) request?.fail(reply);
    else request?.answer(reply);
    await new Promise((resolve) => setImmediate(resolve));
    return request?.have;
  };
  const open = async (reply: Snapshot) => {
    const opened = mirror.sync();
    await answer(reply);
    await opened;
  };
  const waiting = () => [...mirror.view.queue.after(0)].map(({ id }) => id);
  return { mirror, heard, reads, errors, answer, open, waiting };
}

describe("RoomMirror", () => {
  it("opens with the room's history, without reporting it as news", async () => {
    const { mirror, heard, open, waiting } = setup();
    const queue = [queued(1, "a"), queued(3, "b", "closed"), queued(4, "c", "approved")];
    await open(snapshot([6, 7, 8], { queueRev: 4, queue }));
    expect(mirror.view).toMatchObject({ epoch: "e1", seq: 8 });
    expect(mirror.view.replay.oldestSeq).toBe(6);
    expect(waiting()).toEqual(["a"]);
    expect([...mirror.unpublished(0)].map(([id]) => id)).toEqual(["c"]);
    expect(heard).toEqual([]);
  });

  it("applies what was published during a sync, and nothing twice", async () => {
    const { mirror, heard, answer } = setup();
    const opened = mirror.sync();
    for (const rev of [1, 2, 3]) mirror.receive("e1", event(rev));
    await answer(snapshot([1, 2]));
    await opened;
    expect(heard).toEqual(["3:chat:3"]);
    mirror.receive("e1", event(3));
    expect(heard).toEqual(["3:chat:3"]);
  });

  it("reads what it missed when an event is left out", async () => {
    const { mirror, heard, reads, answer, open } = setup();
    await open(snapshot([1]));
    mirror.receive("e1", event(4));
    mirror.receive("e1", event(5));
    expect(heard).toEqual([]);
    const have = await answer(snapshot([2, 3, 4]));
    expect(have).toEqual({ epoch: "e1", seq: 1, queueRev: 0 });
    expect(heard).toEqual(["2:chat:2", "3:chat:3", "4:chat:4", "5:chat:5"]);
    expect(reads).toEqual([]);
  });

  it("reads again if the first answer was too old", async () => {
    const { mirror, heard, answer, open } = setup();
    await open(snapshot([1]));
    void mirror.sync();
    mirror.receive("e1", event(3)); // published after the read, and 2 was lost
    await answer(snapshot([], { seq: 1 }));
    expect(heard).toEqual([]);
    await answer(snapshot([2, 3]));
    expect(heard).toEqual(["2:chat:2", "3:chat:3"]);
  });

  it("starts over if events it lacks are gone from NATS, and keeps the queue", async () => {
    const { mirror, heard, answer, open, waiting } = setup();
    await open(snapshot([1], { queueRev: 1, queue: [queued(1, "a")] }));
    mirror.receive("e1", event(9));
    await answer(snapshot([7, 8, 9], { queueRev: 1 }));
    expect(heard).toEqual(["reset"]);
    expect(mirror.view).toMatchObject({ epoch: "e1", seq: 9 });
    expect(mirror.view.replay.canReplayAfter(1)).toBe(false);
    expect(waiting()).toEqual(["a"]);
  });

  it("starts over under a new epoch, without the old queue", async () => {
    const { mirror, heard, reads, answer, open, waiting } = setup();
    await open(snapshot([1, 2], { queueRev: 1, queue: [queued(1, "a")] }));
    mirror.receive("e2", event(1));
    mirror.receive("e1", event(3));
    await answer(snapshot([1], { epoch: "e2" }));
    expect(heard).toEqual(["reset"]);
    expect(mirror.view).toMatchObject({ epoch: "e2", seq: 1 });
    expect(waiting()).toEqual([]);
    expect(reads).toEqual([]);
  });

  it("keeps an approved event in the queue until the event itself arrives", async () => {
    const { mirror, heard, open, waiting } = setup();
    await open(snapshot([]));
    mirror.receive("e1", queued(1, "a"));
    mirror.receive("e1", queued(2, "a", "approved"));
    expect(waiting()).toEqual(["a"]);
    mirror.receive("e1", event(1, "a"));
    mirror.receive("e1", queued(3, "a", "closed"));
    expect(heard).toEqual(["pending", "1:chat:1", "resolved a"]);
    expect([...mirror.unpublished(0)]).toEqual([]);
  });

  it("works out what happened to the queue while it was not listening", async () => {
    const { mirror, heard, answer, open, waiting } = setup();
    const names = ["gone", "rejected", "approved", "kept"];
    await open(snapshot([], { queueRev: 4, queue: names.map((id, i) => queued(i + 1, id)) }));
    void mirror.sync();
    const queue = [
      queued(4, "kept"),
      queued(6, "rejected", "closed"),
      queued(7, "approved", "approved"),
      queued(8, "new"),
    ];
    await answer(snapshot([], { queueRev: 8, queue }));
    expect(heard).toEqual(["resolved gone", "resolved rejected", "pending"]);
    expect(waiting()).toEqual(["approved", "kept", "new"]);
  });

  it("counts what it has sent for the limit, and stops when it hears back", async () => {
    const { mirror, answer, open } = setup();
    await open(snapshot([]));
    mirror.submitting(submission("a"));
    mirror.submitting(submission("b"));
    expect(mirror.waitingForDecision).toBe(2);
    mirror.receive("e1", queued(1, "a"));
    mirror.stored("a", 1);
    expect(mirror.waitingForDecision).toBe(2);
    mirror.decided("a");
    expect(mirror.waitingForDecision).toBe(1);
    // b came and went while nothing got through.
    mirror.stored("b", 2);
    void mirror.sync();
    await answer(snapshot([], { queueRev: 4, queue: [] }));
    expect(mirror.waitingForDecision).toBe(0);
  });

  it("reports a failed sync, and tries again at the next change", async () => {
    const { mirror, heard, errors, answer, open } = setup();
    await open(snapshot([1]));
    mirror.receive("e1", event(3));
    await answer(new Error("out of reach"));
    expect(errors).toHaveLength(1);
    mirror.receive("e1", event(4));
    await answer(snapshot([2, 3, 4]));
    expect(heard).toEqual(["2:chat:2", "3:chat:3", "4:chat:4"]);
  });

  it("does not take a sync that was already running for an answer to refresh", async () => {
    const { mirror, answer, open } = setup();
    await open(snapshot([1]));
    void mirror.sync();
    let done = false;
    const refreshed = mirror.refresh().then(() => {
      done = true;
    });
    await answer(snapshot([], { seq: 1 }));
    expect(done).toBe(false);
    await answer(snapshot([2]));
    await refreshed;
    expect(mirror.view.seq).toBe(2);
  });
});
