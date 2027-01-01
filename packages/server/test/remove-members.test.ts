import type { IncomingMessage } from "node:http";
import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { z } from "zod";
import {
  createLiveWireServer,
  type LiveWireServer,
  type LiveWireServerOptions,
} from "../src/index.ts";

const events = defineEvents({ chat: z.object({ text: z.string() }) });
type Events = typeof events.schemas;

/** A promise the test settles by hand, to hold a hook open. */
function gate() {
  let open: (value: boolean) => void = () => {};
  const promise = new Promise<boolean>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

describe("removeMembers", () => {
  let server: LiveWireServer<Events>;
  const clients: LiveWireClient<Events>[] = [];

  async function start(options: Partial<LiveWireServerOptions<Events>> = {}) {
    server = await createLiveWireServer({ events, host: "127.0.0.1", ...options });
  }

  function connect(user: string) {
    const client = createLiveWireClient({
      url: `ws://127.0.0.1:${server.port}/${user}`,
      events,
      WebSocket,
      reconnect: { baseDelayMs: 1, maxDelayMs: 1 },
    });
    clients.push(client);
    const errors: string[] = [];
    client.onError(({ code, roomId }) => errors.push(`${roomId}:${code}`));
    const heard: string[] = [];
    client.on("chat", ({ text }, { roomId }) => heard.push(`${roomId}:${text}`));
    return { client, errors, heard };
  }

  async function join(user: string, ...roomIds: string[]) {
    const connected = connect(user);
    for (const roomId of roomIds) await connected.client.join(roomId);
    return connected;
  }

  const remove = (user: string, roomId = "r") =>
    server.removeMembers(roomId, ({ url }) => url === `/${user}`);

  afterEach(async () => {
    for (const client of clients.splice(0)) client.close();
    await server.close();
  });

  it("removes every connection of one person from one room, and nobody else", async () => {
    await start();
    const [phone, laptop] = [await join("ann", "r", "q"), await join("ann", "r")];
    const bob = await join("bob", "r");
    expect(remove("ann")).toBe(2);
    expect(server.roomSize("r")).toBe(1);

    await server.broadcast("r", "chat", { text: "hi" });
    await server.broadcast("q", "chat", { text: "still here" });
    await expect.poll(() => bob.heard).toEqual(["r:hi"]);
    await expect.poll(() => phone.heard).toEqual(["q:still here"]);
    expect(phone.errors).toEqual(["r:join_forbidden"]);
    await expect.poll(() => laptop.errors).toEqual(["r:join_forbidden"]);
    expect(laptop.heard).toEqual([]);
    expect(remove("ann")).toBe(0);
    expect(remove("ann", "no-such-room")).toBe(0);
  });

  it("does not let the client come back by itself, but lets it ask again", async () => {
    await start();
    const { client, errors } = await join("ann", "r", "q");
    remove("ann");
    await expect.poll(() => errors).toEqual(["r:join_forbidden"]);
    // The server drops a connection that sends too large a frame, and the client comes back.
    client.emit("q", "chat", { text: "x".repeat(64 * 1024) });
    await expect.poll(() => errors.length).toBe(2);
    await expect.poll(() => server.roomSize("q")).toBe(1);
    expect(server.roomSize("r")).toBe(0);
    // Nothing but onJoin keeps anyone out.
    await client.join("r");
    expect(server.roomSize("r")).toBe(1);
  });

  it("ends a join that onJoin allowed or is still thinking about", async () => {
    const verdict = gate();
    let asked = 0;
    await start({
      onJoin: () => {
        asked += 1;
        return verdict.promise;
      },
    });
    const { client, errors } = connect("ann");
    const joined = client.join("r");
    joined.catch(() => {});
    await expect.poll(() => asked).toBe(1);
    expect(remove("ann")).toBe(1);
    // What the hook decided from before the ban must not count.
    verdict.open(true);
    await expect(joined).rejects.toThrow(/Removed from this room/);
    await client.join("other");
    expect(server.roomSize("r")).toBe(0);
    expect(errors).toEqual(["r:join_forbidden"]);
  });

  it("tells a member once if it was just asking for a replay", async () => {
    let verdict: boolean | Promise<boolean> = true;
    let asked = 0;
    await start({
      onJoin: () => {
        asked += 1;
        return verdict;
      },
    });
    const { client, errors } = await join("ann", "r");
    const slow = gate();
    verdict = slow.promise;
    client.join("r").catch(() => {});
    await expect.poll(() => asked).toBe(2);
    expect(remove("ann")).toBe(1);
    expect(server.roomSize("r")).toBe(0);
    slow.open(true);
    await client.join("other");
    expect(server.roomSize("r")).toBe(0);
    expect(errors).toEqual(["r:join_forbidden"]);
  });

  it("refuses an emit that onEmit was still thinking about", async () => {
    const verdict = gate();
    let asked = false;
    await start({
      onEmit: () => {
        asked = true;
        return verdict.promise;
      },
    });
    const [ann, bob] = [await join("ann", "r"), await join("bob", "r")];
    ann.client.emit("r", "chat", { text: "one last thing" });
    await expect.poll(() => asked).toBe(true);
    remove("ann");
    verdict.open(true);
    await expect.poll(() => ann.errors).toEqual(["r:join_forbidden", "r:not_in_room"]);
    expect(await server.broadcast("r", "chat", { text: "first" })).toBe(1);
    await expect.poll(() => bob.heard).toEqual(["r:first"]);
  });

  it("removes nobody if the function throws or does not answer true", async () => {
    await start();
    await join("ann", "r");
    await join("bob", "r");
    expect(() =>
      server.removeMembers("r", ({ url }) => {
        if (url === "/bob") throw new Error("oops");
        return true;
      }),
    ).toThrow("oops");
    // What a JavaScript caller could write by mistake.
    expect(server.removeMembers("r", () => JSON.parse("{}"))).toBe(0);
    expect(server.roomSize("r")).toBe(2);
  });

  describe("removePerson", () => {
    const users = new WeakMap<IncomingMessage, string>();
    const identify = (request: IncomingMessage) => users.get(request);

    it("removes by the name that identify gives", async () => {
      await start({ identify: ({ url }) => url?.slice(1) });
      const [phone, laptop] = [await join("ann", "r", "q"), await join("ann", "r")];
      const bob = await join("bob", "r");
      await server.removePerson("r", "ann");
      expect([server.roomSize("r"), server.roomSize("q")]).toEqual([1, 1]);
      await expect.poll(() => phone.errors).toEqual(["r:join_forbidden"]);
      await expect.poll(() => laptop.errors).toEqual(["r:join_forbidden"]);
      expect(bob.errors).toEqual([]);
    });

    it("ends a join whose hook does not know yet who it is", async () => {
      const verdict = gate();
      let asked = 0;
      await start({
        identify,
        onJoin: async ({ request }) => {
          asked += 1;
          const answer = await verdict.promise;
          users.set(request, request.url?.slice(1) ?? "");
          return answer;
        },
      });
      const [ann, bob] = [connect("ann"), connect("bob")];
      const joined = ann.client.join("r");
      joined.catch(() => {});
      const other = bob.client.join("r");
      await expect.poll(() => asked).toBe(2);
      await server.removePerson("r", "ann");
      verdict.open(true);
      await expect(joined).rejects.toThrow(/Removed from this room/);
      await other;
      expect(server.roomSize("r")).toBe(1);
      expect(ann.errors).toEqual(["r:join_forbidden"]);
    });

    it("leaves a connection alone that identify fails on, and removes the others", async () => {
      const failed: unknown[] = [];
      await start({
        identify: ({ url }) => {
          if (url === "/bob") throw new Error("no session");
          return url?.slice(1);
        },
        onHookError: (error) => failed.push(error),
      });
      await join("bob", "r");
      await join("ann", "r");
      await server.removePerson("r", "ann");
      expect(server.roomSize("r")).toBe(1);
      expect(failed).toHaveLength(1);
    });

    it("refuses to run without identify or without a name", async () => {
      await start();
      expect(() => server.removePerson("r", "ann")).toThrow(/needs the option identify/);
      await server.close();
      await start({ identify });
      expect(() => server.removePerson("r", "")).toThrow(/name of a person/);
    });
  });
});
