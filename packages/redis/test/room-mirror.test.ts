import { describe, expect, it } from "vitest";
import { record, say } from "../../server/test/adapter-contract.ts";
import { type Change, parseChange, type Snapshot } from "../src/messages.ts";
import { type Position, RoomMirror } from "../src/room-mirror.ts";

const event = (rev: number, seq = rev, epoch = "e1"): Change => ({
  epoch,
  rev,
  kind: "event",
  name: seq,
  event: say(seq),
});
const queued = (id: string, rev: number) => ({ id, rev, event: say(id) });
const snapshot = (rev: number, seqs: number[], rest: Partial<Snapshot> = {}): Snapshot => ({
  epoch: "e1",
  rev,
  seq: seqs.at(-1) ?? 0,
  events: seqs.map(say),
  queue: [],
  ...rest,
});

// Races that a real Redis produces only now and then. Here the test answers each read itself.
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
  return { mirror, heard, reads, errors, answer, open };
}

describe("RoomMirror", () => {
  it("opens with the room's history, without reporting it as news", async () => {
    const { mirror, heard, open } = setup();
    await open(snapshot(9, [6, 7, 8], { queue: [queued("a", 4)] }));
    expect(mirror.view).toMatchObject({ epoch: "e1", seq: 8 });
    expect(mirror.view.replay.oldestSeq).toBe(6);
    expect(mirror.view.queue.size).toBe(1);
    expect(heard).toEqual([]);
  });

  it("applies what was published during a sync, and nothing twice", async () => {
    const { mirror, heard, answer } = setup();
    const opened = mirror.sync();
    for (const rev of [1, 2, 3]) mirror.receive(event(rev));
    await answer(snapshot(2, [1, 2]));
    await opened;
    expect(heard).toEqual(["3:chat:3"]);
    mirror.receive(event(3));
    expect(heard).toEqual(["3:chat:3"]);
  });

  it("reads what it missed when a rev is left out", async () => {
    const { mirror, heard, reads, answer, open } = setup();
    await open(snapshot(1, [1]));
    mirror.receive(event(4));
    mirror.receive(event(5));
    expect(heard).toEqual([]);
    expect(await answer(snapshot(4, [2, 3, 4]))).toEqual({ epoch: "e1", rev: 1, seq: 1 });
    expect(heard).toEqual(["2:chat:2", "3:chat:3", "4:chat:4", "5:chat:5"]);
    expect(reads).toEqual([]);
  });

  it("reads again if the first answer was too old", async () => {
    const { mirror, heard, answer, open } = setup();
    await open(snapshot(1, [1]));
    void mirror.sync();
    mirror.receive(event(3)); // published after the read, and 2 was lost
    await answer(snapshot(1, []));
    expect(heard).toEqual([]);
    await answer(snapshot(3, [2, 3]));
    expect(heard).toEqual(["2:chat:2", "3:chat:3"]);
  });

  it("starts over if events it lacks are gone from Redis", async () => {
    const { mirror, heard, answer, open } = setup();
    await open(snapshot(1, [1]));
    mirror.receive(event(9));
    await answer(snapshot(9, [7, 8, 9]));
    expect(heard).toEqual(["reset"]);
    expect(mirror.view).toMatchObject({ epoch: "e1", seq: 9 });
    expect(mirror.view.replay.canReplayAfter(1)).toBe(false);
  });

  it("starts over under a new epoch, and ignores what is left of the old one", async () => {
    const { mirror, heard, reads, answer, open } = setup();
    await open(snapshot(2, [1, 2]));
    mirror.receive(event(1, 1, "e2"));
    mirror.receive(event(3));
    await answer(snapshot(1, [1], { epoch: "e2" }));
    expect(heard).toEqual(["reset"]);
    expect(mirror.view).toMatchObject({ epoch: "e2", seq: 1 });
    expect(reads).toEqual([]);
  });

  it("passes on what was decided, unless a server with live-wire 0.1 did not say", async () => {
    const { mirror, heard, open } = setup();
    const queue = ["a", "b", "c"].map((id, i) => queued(id, i + 1));
    await open(snapshot(3, [], { queue }));
    mirror.receive(parseChange("e1 4 resolved a approved"));
    mirror.receive(parseChange("e1 5 resolved b rejected"));
    mirror.receive(parseChange("e1 6 resolved c "));
    expect(heard).toEqual(["approved a", "rejected b", "resolved c"]);
  });

  it("works out what happened to the queue while it was not listening", async () => {
    const { mirror, heard, answer, open } = setup();
    await open(snapshot(2, [], { queue: [queued("a", 1), queued("b", 2)] }));
    void mirror.sync();
    await answer(snapshot(4, [], { queue: [queued("b", 2), queued("c", 4)] }));
    expect(heard).toEqual(["resolved a", "pending"]);
    expect([...mirror.view.queue.after(0)].map(({ id }) => id)).toEqual(["b", "c"]);
  });

  it("reports a failed sync, and tries again at the next change", async () => {
    const { mirror, heard, errors, answer, open } = setup();
    await open(snapshot(1, [1]));
    mirror.receive(event(3));
    await answer(new Error("out of reach"));
    expect(errors).toHaveLength(1);
    mirror.receive(event(4));
    await answer(snapshot(4, [2, 3, 4]));
    expect(heard).toEqual(["2:chat:2", "3:chat:3", "4:chat:4"]);
  });

  it("does not take a sync that was already running for an answer to refresh", async () => {
    const { mirror, answer, open } = setup();
    await open(snapshot(1, [1]));
    void mirror.sync();
    let done = false;
    const refreshed = mirror.refresh().then(() => {
      done = true;
    });
    await answer(snapshot(1, []));
    expect(done).toBe(false);
    await answer(snapshot(2, [2]));
    await refreshed;
    expect(mirror.view.seq).toBe(2);
  });
});
