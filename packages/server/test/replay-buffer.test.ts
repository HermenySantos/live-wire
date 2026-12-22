import { describe, expect, it } from "vitest";
import { ReplayBuffer } from "../src/replay-buffer.ts";

function filled(capacity: number, count: number): ReplayBuffer {
  const buffer = new ReplayBuffer(capacity);
  for (let seq = 1; seq <= count; seq++) buffer.push(seq, `frame-${seq}`, seq * 100);
  return buffer;
}

describe("ReplayBuffer", () => {
  it("returns a frame by seq", () => {
    const buffer = filled(5, 4);
    expect([1, 2, 3, 4].map((seq) => buffer.get(seq))).toEqual([
      "frame-1",
      "frame-2",
      "frame-3",
      "frame-4",
    ]);
    expect(buffer.get(5)).toBeUndefined();
  });

  it("knows when each frame it holds was issued", () => {
    const buffer = filled(3, 10);
    expect([7, 8, 10, 11].map((seq) => buffer.timeOf(seq))).toEqual([
      undefined,
      800,
      1000,
      undefined,
    ]);
  });

  it("can replay everything after a seq it still covers", () => {
    expect(filled(5, 4).canReplayAfter(0)).toBe(true);
  });

  it("covers a caught-up client, which has nothing to replay", () => {
    expect(filled(5, 4).canReplayAfter(4)).toBe(true);
    expect(new ReplayBuffer(5).canReplayAfter(0)).toBe(true);
    expect(new ReplayBuffer(5).get(1)).toBeUndefined();
  });

  it("never holds more than its capacity", () => {
    const buffer = filled(3, 10);
    expect(buffer.size).toBe(3);
    expect(buffer.oldestSeq).toBe(8);
    expect([7, 8, 9, 10].map((seq) => buffer.get(seq))).toEqual([
      undefined,
      "frame-8",
      "frame-9",
      "frame-10",
    ]);
  });

  it("cannot replay once the next frame has been evicted", () => {
    expect(filled(3, 10).canReplayAfter(7)).toBe(true);
    expect(filled(3, 10).canReplayAfter(6)).toBe(false);
  });

  it("cannot replay for a seq ahead of the room", () => {
    expect(filled(3, 2).canReplayAfter(5)).toBe(false);
  });
});
