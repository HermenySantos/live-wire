import { IncomingMessage } from "node:http";
import { Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import type { Adapter, AdapterContext, AdapterFactory, RoomListener } from "../src/index.ts";

export const context: AdapterContext = {
  replayBufferSize: 3,
  roomGraceMs: 200,
  maxPendingPerRoom: 2,
  onError: () => {},
  onUsage: () => {},
  onRemoval: () => {},
};

/** Writes down what an adapter reports, one line per call. */
export function record() {
  const heard: string[] = [];
  const listener: RoomListener = {
    onEvent: ({ seq, type, frame }) => {
      heard.push(`${seq}:${type}:${JSON.stringify(JSON.parse(frame).data)}`);
    },
    onPending: () => heard.push("pending"),
    onResolved: ({ id }, decision) => heard.push(`${decision ?? "resolved"} ${id}`),
    onReset: () => heard.push("reset"),
  };
  return { heard, listener };
}

export const submittedBy = new IncomingMessage(new Socket());
export const say = (data: unknown) => ({ type: "chat", data, ts: 5 });
export const submission = (id: string) => ({ ...say(id), id, submittedBy });

/** What the server relies on, whichever adapter it uses. */
export function describeAdapter(name: string, factory: () => AdapterFactory): void {
  describe(`${name}, as an adapter`, () => {
    let adapter: Adapter;
    const start = async (options: Partial<AdapterContext> = {}) => {
      adapter = await factory()({ ...context, ...options });
    };
    const itemIn = (view: Awaited<ReturnType<Adapter["open"]>>, id: string) => {
      const item = view.queue.get(id);
      if (!item) throw new Error(`${id} is not in the queue`);
      return item;
    };

    afterEach(() => adapter.close());

    it("numbers events from 1 and reports them in order", async () => {
      await start();
      const { heard, listener } = record();
      const view = await adapter.open("r", listener);
      expect(view.seq).toBe(0);
      // Payloads must come through unchanged, whatever stores them.
      const payloads = [[], {}, 1e21, 0.1, "é\u2028 1 2\n", null, { a: [{}] }];
      const seqs = await Promise.all(payloads.map((data) => adapter.append("r", say(data))));
      expect(seqs).toEqual([1, 2, 3, 4, 5, 6, 7]);
      const expected = payloads.map((data, i) => `${i + 1}:chat:${JSON.stringify(data)}`);
      await expect.poll(() => heard).toEqual(expected);
      expect(view.seq).toBe(7);
      expect(view.replay.oldestSeq).toBe(5);
      expect(view.replay.timeOf(5)).toBe(5);
    });

    it("keeps no event for a room that nobody has opened", async () => {
      await start();
      expect(await adapter.append("r", say(1))).toBe(0);
      const view = await adapter.open("r", record().listener);
      expect(view.seq).toBe(0);
    });

    it("keeps a released room for the grace period", async () => {
      await start();
      const first = await adapter.open("r", record().listener);
      const { epoch } = first;
      await adapter.append("r", say(1));
      await adapter.submit("r", submission("a"));
      adapter.release("r");
      expect(await adapter.append("r", say(2))).toBe(2);

      const view = await adapter.open("r", record().listener);
      expect(view).toMatchObject({ epoch, seq: 2 });
      expect(view.replay.canReplayAfter(0)).toBe(true);
      expect(itemIn(view, "a").data).toBe("a");
    });

    it("moves an event out of the queue once, by approval or rejection", async () => {
      await start();
      const { heard, listener } = record();
      const view = await adapter.open("r", listener);
      expect(await adapter.submit("r", submission("a"))).toBe("queued");
      expect(await adapter.submit("r", submission("b"))).toBe("queued");
      expect(await adapter.submit("r", submission("c"))).toBe("full");
      await expect.poll(() => view.queue.size).toBe(2);
      const [a, b] = [itemIn(view, "a"), itemIn(view, "b")];
      expect(a.submittedBy).toBe(submittedBy);
      expect(b.position).toBeGreaterThan(a.position);

      expect(await adapter.approve("r", b, 9)).toBe(1);
      expect(await adapter.approve("r", b, 9)).toBeUndefined();
      expect(await adapter.reject("r", b)).toBe(false);
      expect(await adapter.reject("r", a)).toBe(true);
      expect(await adapter.submit("r", submission("c"))).toBe("queued");
      await expect
        .poll(() => heard)
        .toEqual(["pending", "pending", '1:chat:"b"', "approved b", "rejected a", "pending"]);
      expect(view.replay.timeOf(1)).toBe(9);
    });

    it("keeps rooms apart", async () => {
      await start();
      const [red, blue] = [record(), record()];
      await adapter.open("red", red.listener);
      await adapter.open("blue", blue.listener);
      await adapter.append("red", say(1));
      expect(await adapter.append("blue", say(2))).toBe(1);
      await expect.poll(() => blue.heard).toEqual(["1:chat:2"]);
      expect(red.heard).toEqual(["1:chat:1"]);
    });
  });
}
