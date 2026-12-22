// A small outside project that uses the packed packages. scripts/test-packages.ts installs them
// from tarballs, checks these types against the published declarations and runs the result.
import assert from "node:assert/strict";
import { createLiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { natsAdapter } from "@live-wire/nats";
import { useLiveEvent } from "@live-wire/react";
import { redisAdapter } from "@live-wire/redis";
import { createLiveWireServer } from "@live-wire/server";
import { WebSocket } from "ws";
import { z } from "zod";

const events = defineEvents({ vote: z.object({ option: z.enum(["tabs", "spaces"]) }) });

const server = await createLiveWireServer({ events, port: 0 });
const client = createLiveWireClient({ url: `ws://127.0.0.1:${server.port}`, events, WebSocket });

const received = new Promise<unknown>((resolve) => {
  client.on("vote", ({ option }) => {
    // Fails to compile if the published types have turned into `any`.
    // @ts-expect-error
    const wrong: number = option;
    resolve(wrong);
  });
});
await client.join("poll:1");
// @ts-expect-error "both" is not an option.
assert.throws(() => client.emit("poll:1", "vote", { option: "both" }), TypeError);
client.emit("poll:1", "vote", { option: "tabs" });
assert.equal(await received, "tabs");

// Hooks only run inside a component, so this checks the types and that the package loads.
export function useVotes(onVote: (option: "tabs" | "spaces") => void): void {
  useLiveEvent(client, "poll:1", "vote", ({ option }) => onVote(option));
}

// Only loaded and created: they connect when a server starts with them.
assert.equal(typeof redisAdapter({ url: "redis://localhost:6379" }), "function");
assert.equal(typeof natsAdapter({ servers: "nats://localhost:4222" }), "function");

client.close();
await server.close();
