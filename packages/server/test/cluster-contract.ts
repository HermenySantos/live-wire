import type { IncomingMessage } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { expect, it } from "vitest";
import type { cluster } from "./cluster.ts";

/** What clients see of rooms on several servers, whichever adapter shares them. */
export function itSharesRooms({ start, connect, join, errors }: ReturnType<typeof cluster>): void {
  it("gives everyone the same order while clients on every server emit", async () => {
    const servers = await Promise.all([start(), start(), start()]);
    const members = await Promise.all([...servers, ...servers].map((server) => join(server)));
    members.forEach(({ client }, sender) => {
      for (let n = 0; n < 50; n++) client.emit("r", "chat", `${sender}-${n}`);
    });
    const [first, ...others] = members;
    await expect.poll(() => first?.heard.length).toBe(300);
    for (const { heard } of others) await expect.poll(() => heard).toEqual(first?.heard);
    const seqs = first?.heard.map((line) => Number.parseInt(line, 10));
    expect(seqs).toEqual(Array.from({ length: 300 }, (_, i) => i + 1));
    // Each sender's own events are in the order it sent them.
    for (let sender = 0; sender < members.length; sender++) {
      const own = first?.heard.map((line) => line.split(":")[1] ?? "");
      expect(own?.filter((text) => text.startsWith(`${sender}-`))).toEqual(
        Array.from({ length: 50 }, (_, n) => `${sender}-${n}`),
      );
    }
    expect(errors).toEqual([]);
  });

  it("replays what a client missed when it comes back to another server", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(a);
    await a.broadcast("r", "chat", "one");
    await expect.poll(() => ann.heard).toEqual(["1:one"]);
    const position = { sinceSeq: ann.client.lastSeq("r"), epoch: ann.client.epoch("r") ?? "" };
    ann.client.close();
    // Nobody is in the room on b yet, and it can still be broadcast to from there.
    expect(await b.broadcast("r", "chat", "two")).toBe(2);
    expect(await b.broadcast("r", "chat", "three")).toBe(3);

    const back = connect(b);
    await back.client.join("r", position);
    await expect.poll(() => back.heard).toEqual(["2:two", "3:three"]);
    expect(back.resyncs).toEqual([]);
  });

  it("shares the moderation queue, and lets one decision win", async () => {
    const log: unknown[] = [];
    const options = {
      onModeration: ({ action, data, submittedBy }: Record<string, unknown>) =>
        log.push([action, data, submittedBy !== undefined]) as never,
    };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const [ann, one, two] = [await join(a), await join(a, "mod"), await join(b, "mod")];
    for (const text of ["x", "y"]) ann.client.emit("r", "question", text);
    await expect.poll(one.waiting).toEqual(["x", "y"]);
    await expect.poll(two.waiting).toEqual(["x", "y"]);

    one.client.approve("r", one.find("x"));
    two.client.approve("r", two.find("x"));
    await expect.poll(() => [...one.codes, ...two.codes]).toEqual(["not_pending"]);
    two.client.approve("r", two.find("y"));
    await expect.poll(() => ann.heard).toEqual(["1:x", "2:y"]);
    await expect.poll(one.waiting).toEqual([]);
    await expect.poll(two.waiting).toEqual([]);
    await expect.poll(() => log.length).toBe(4);
    // Only the server that holds the sender's connection knows who it was.
    expect(log).toContainEqual(["submitted", "y", true]);
    expect(log).toContainEqual(["approved", "y", false]);
  });

  it("tells a sender what a moderator on another server decided", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const [ann, bob, mod] = [await join(a), await join(a), await join(b, "mod")];
    const ids = ["x", "y"].map((text) => ann.client.emit("r", "question", text));
    await expect.poll(mod.waiting).toEqual(["x", "y"]);
    mod.client.reject("r", mod.find("x"));
    mod.client.approve("r", mod.find("y"));
    await expect.poll(() => ann.decisions).toEqual([`${ids[0]}:rejected`, `${ids[1]}:approved`]);
    expect([...bob.decisions, ...mod.decisions]).toEqual([]);
  });

  it("shows a moderator who joins late what was submitted on another server", async () => {
    const [a, b] = await Promise.all([start(), start()]);
    const ann = await join(a);
    for (const text of ["x", "y", "z"]) ann.client.emit("r", "question", text);
    // A second emit is only accepted after the first, so after this one all three are in.
    ann.client.emit("r", "chat", "done");
    await expect.poll(() => ann.heard).toEqual(["1:done"]);
    const mod = await join(b, "mod");
    await expect.poll(mod.waiting).toEqual(["x", "y", "z"]);
  });

  const userOf = ({ url }: IncomingMessage) => url?.split("user=")[1];

  it("holds a person to one limit on all servers", async () => {
    const options = { limitBy: userOf, maxEmitsPerMinute: { chat: 3 } };
    const [a, b] = await Promise.all([start(options), start(options)]);
    const [phone, laptop, bob] = [await join(a), await join(b), await join(b, "bob")];
    for (const text of ["1", "2", "3"]) phone.client.emit("r", "chat", text);
    await expect.poll(() => bob.heard.length).toBe(3);
    await sleep(300); // they tell each other ten times per second
    laptop.client.emit("r", "chat", "4");
    await expect.poll(() => laptop.codes).toEqual(["rate_limited"]);
    bob.client.emit("r", "chat", "mine");
    await expect.poll(() => bob.heard.at(-1)).toBe("4:mine");
    expect(errors).toEqual([]);
  });

  it("removes a person from a room on every server, and nobody else", async () => {
    const options = { identify: userOf };
    const [a, b, c] = await Promise.all([start(options), start(options), start(options)]);
    const [phone, laptop] = [await join(a), await join(b)];
    const bob = await join(b, "bob");
    await laptop.client.join("other");
    await a.broadcast("r", "chat", "before");
    await expect.poll(() => laptop.heard).toEqual(["1:before"]);

    // From a server that they are not connected to.
    await c.removePerson("r", "ann");
    await expect.poll(() => phone.codes).toEqual(["join_forbidden"]);
    await expect.poll(() => laptop.codes).toEqual(["join_forbidden"]);
    await c.broadcast("r", "chat", "after");
    await c.broadcast("other", "chat", "still here");
    await expect.poll(() => bob.heard).toEqual(["1:before", "2:after"]);
    await expect.poll(() => laptop.heard).toEqual(["1:before", "1:still here"]);
    expect(phone.heard).toEqual(["1:before"]);

    // It happens once. A later start or a second removal does not bring it back.
    await phone.client.join("r");
    const d = await start(options);
    const tablet = await join(d);
    await c.removePerson("r", "bob");
    await expect.poll(() => bob.codes).toEqual(["join_forbidden"]);
    expect([a.roomSize("r"), d.roomSize("r")]).toEqual([1, 1]);
    expect([phone.codes, tablet.codes]).toEqual([["join_forbidden"], []]);
    expect(errors).toEqual([]);
  });
}
