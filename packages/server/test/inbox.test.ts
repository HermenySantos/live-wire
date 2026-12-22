import { describe, expect, it } from "vitest";
import { Inbox } from "../src/inbox.ts";

function setup() {
  const log: string[] = [];
  const inbox = new Inbox({ pause: () => log.push("pause"), resume: () => log.push("resume") });
  return { log, inbox };
}

describe("Inbox", () => {
  it("runs work that does not wait at once, without pausing the socket", () => {
    const { log, inbox } = setup();
    inbox.push(() => void log.push("a"));
    inbox.push(() => void log.push("b"));
    expect(log).toEqual(["a", "b"]);
  });

  it("pauses the socket and holds later work while one task waits", async () => {
    const { log, inbox } = setup();
    let open: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    inbox.push(() => gate.then(() => void log.push("a")));
    inbox.push(() => void log.push("b"));
    inbox.push(async () => void log.push("c"));
    inbox.push(() => void log.push("d"));
    expect(log).toEqual(["pause"]);

    open();
    await expect.poll(() => log.at(-1)).toBe("d");
    expect(log).toEqual(["pause", "a", "resume", "b", "c", "pause", "resume", "d"]);
  });
});
