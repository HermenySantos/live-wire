import { beforeEach, describe, expect, it } from "vitest";
import { type FoundRoom, KnownEpochs } from "../src/known-epochs.ts";

describe("KnownEpochs", () => {
  let now: number;
  let questions: { answer: (found?: FoundRoom) => void; fail: (error: Error) => void }[];
  let known: KnownEpochs;

  beforeEach(() => {
    now = 0;
    questions = [];
    const find = () =>
      new Promise<FoundRoom | undefined>((answer, fail) => questions.push({ answer, fail }));
    known = new KnownEpochs(find, 5, () => now);
  });

  /** Ask, and answer at once. */
  const learn = async (epoch: string, lifeMs: number) => {
    const asked = known.get("r");
    questions.at(-1)?.answer({ epoch, lifeMs });
    expect(await asked).toBe(epoch);
  };
  const settle = () => new Promise((resolve) => setImmediate(resolve));

  it("asks once, until shortly before the room may end", async () => {
    await learn("a", 100);
    now = 94;
    expect(await known.get("r")).toBe("a");
    expect(questions).toHaveLength(1);
    now = 95;
    await learn("b", 100);
    expect(questions).toHaveLength(2);
  });

  it("counts a room's life from the question and not from the answer", async () => {
    const asked = known.get("r");
    now = 50;
    questions[0]?.answer({ epoch: "a", lifeMs: 100 });
    await asked;
    now = 95;
    void known.get("r");
    expect(questions).toHaveLength(2);
  });

  it("asks once for many events at the same time", async () => {
    const all = Promise.all([known.get("r"), known.get("r"), known.get("r")]);
    questions[0]?.answer({ epoch: "a", lifeMs: 100 });
    expect(await all).toEqual(["a", "a", "a"]);
    expect(questions).toHaveLength(1);
  });

  it("does not share the answer that there is no room, or a failure", async () => {
    for (const end of ["none", "failure"]) {
      questions = [];
      const first = known.get("r").catch(() => "failed");
      const second = known.get("r");
      if (end === "none") questions[0]?.answer(undefined);
      else questions[0]?.fail(new Error("no"));
      expect(await first).toBe(end === "none" ? undefined : "failed");
      await settle();
      // The room was opened after the first question.
      questions[1]?.answer({ epoch: end, lifeMs: 0 });
      expect(await second).toBe(end);
    }
  });

  it("forgets an epoch, but not the one that replaced it", async () => {
    await learn("a", 100);
    known.forget("r", "a");
    await learn("b", 100);
    known.forget("r", "a");
    expect(await known.get("r")).toBe("b");
    expect(questions).toHaveLength(2);
  });

  it.each(["forget", "clear"])("does not remember an answer from before a %s", async (how) => {
    const old = known.get("r");
    if (how === "forget") known.forget("r", "a");
    else known.clear();
    questions[0]?.answer({ epoch: "a", lifeMs: 100 });
    await old;
    await learn("b", 100);
    expect(await known.get("r")).toBe("b");
  });
});
