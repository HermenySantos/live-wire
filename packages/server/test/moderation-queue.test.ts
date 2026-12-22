import { IncomingMessage } from "node:http";
import { Socket } from "node:net";
import { describe, expect, it } from "vitest";
import { ModerationQueue } from "../src/moderation-queue.ts";

const submittedBy = new IncomingMessage(new Socket());
const say = (text: string) => ({ type: "chat", data: { text }, ts: 5, submittedBy });

function setup(capacity = 10) {
  const queue = new ModerationQueue("r", capacity);
  const add = (text: string) => {
    const item = queue.add(say(text));
    if (!item) throw new Error("the queue is full");
    return item;
  };
  const texts = (position = 0) => [...queue.after(position)].map(({ data }) => data);
  return { queue, add, texts };
}

describe("ModerationQueue", () => {
  it("lists what waits after a position, oldest first", () => {
    const { queue, add, texts } = setup();
    const [a, b] = [add("a"), add("b"), add("c")];
    expect(texts()).toEqual([{ text: "a" }, { text: "b" }, { text: "c" }]);
    expect(texts(a.position)).toEqual([{ text: "b" }, { text: "c" }]);
    queue.take(b.id);
    expect(texts(a.position)).toEqual([{ text: "c" }]);
  });

  it("encodes the frame that moderators get, without who sent it", () => {
    const { id, frame } = setup().add("a");
    expect(JSON.parse(frame)).toEqual({
      v: 1,
      kind: "pending",
      roomId: "r",
      id,
      ts: 5,
      type: "chat",
      data: { text: "a" },
    });
  });

  it("gives an event out only once", () => {
    const { queue, add } = setup();
    const item = add("a");
    expect(queue.take(item.id)).toBe(item);
    expect(queue.take(item.id)).toBeUndefined();
    expect(queue.take("unknown")).toBeUndefined();
  });

  it("refuses events while it is full", () => {
    const { queue, add } = setup(2);
    const first = add("a");
    add("b");
    expect(queue.add(say("c"))).toBeUndefined();
    queue.take(first.id);
    expect(queue.add(say("c"))).toBeDefined();
  });
});
