import { IncomingMessage } from "node:http";
import { Socket } from "node:net";
import { describe, expect, it } from "vitest";
import { ModerationQueue } from "../src/moderation-queue.ts";

const submittedBy = new IncomingMessage(new Socket());

function setup() {
  const queue = new ModerationQueue("r");
  const add = (text: string) => {
    const id = `id-${text}`;
    queue.add({ id, type: "chat", data: { text }, ts: 5, submittedBy }, queue.size + 1);
    const item = queue.get(id);
    if (!item) throw new Error("it was not added");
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
});
