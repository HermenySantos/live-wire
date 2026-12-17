import { describe, expect, it } from "vitest";
import { ReplayBuffer } from "../src/replay-buffer.ts";

function filled(capacity: number, count: number): ReplayBuffer {
  const buffer = new ReplayBuffer(capacity);
  for (let seq = 1; seq <= count; seq++) buffer.push(seq, `frame-${seq}`);
  return buffer;
}

describe("ReplayBuffer", () => {
  it("returns the frames after sinceSeq, in order", () => {
    expect(filled(5, 4).since(1)).toEqual(["frame-2", "frame-3", "frame-4"]);
  });

  it("has nothing to replay for a caught-up client", () => {
    expect(filled(5, 4).since(4)).toEqual([]);
    expect(new ReplayBuffer(5).since(0)).toEqual([]);
  });

  it("never holds more than its capacity", () => {
    const buffer = filled(3, 10);
    expect(buffer.size).toBe(3);
    expect(buffer.oldestSeq).toBe(8);
    expect(buffer.since(7)).toEqual(["frame-8", "frame-9", "frame-10"]);
  });

  it("is unavailable once sinceSeq + 1 has been evicted", () => {
    expect(filled(3, 10).since(6)).toBeUndefined();
  });

  it("is unavailable when sinceSeq is ahead of the room", () => {
    expect(filled(3, 2).since(5)).toBeUndefined();
  });
});
