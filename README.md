# live-wire

[![CI](https://github.com/HermenySantos/live-wire/actions/workflows/ci.yml/badge.svg)](https://github.com/HermenySantos/live-wire/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

**Type-safe real-time events for live experiences.** Define every WebSocket event once with
Zod. The server and the browser both get full type safety and runtime validation, with no
hand-written message types and no drift between the two ends of the wire.

> **Status: early.** Version 0.1.0 is [on npm](https://www.npmjs.com/org/live-wire). It has replay,
> reconnect, back-pressure, authorization hooks and moderation, on one server or on several with Redis
> or NATS. No real event has run on it so far, and APIs may change between 0.x versions. What is in
> 0.1.0, and what is missing, is in the [changelog](./CHANGELOG.md).

## Why

Live events (a conference keynote, a product launch, a stadium screen, a classroom quiz) are
the worst time for a real-time system to surprise you. Everyone connects in the same minute,
networks are flaky, and you cannot ask the audience to refresh and try again. The failure
modes are predictable:

- **Schema drift.** The server renames a field, the browser keeps sending the old shape, and
  nothing fails until production. live-wire derives both ends from one schema and validates
  every frame at the boundary.
- **Thundering herds.** Thousands of clients join many rooms at the same moment. Fan-out has
  to stay cheap and slow clients must not stall fast ones.
- **Lost or reordered messages.** Mobile clients drop and reconnect constantly. Every event
  carries a per-room sequence number so clients can detect gaps and replay what they missed.
- **Unmoderated content on a big screen.** User-generated messages often need a human to
  approve them before they reach everyone. That should be a first-class step, not a hack.

## Quick start

```sh
npm install @live-wire/server @live-wire/core zod   # on the server
npm install @live-wire/client @live-wire/core zod   # in the browser app
```

Then follow the [example](#example) below. To try the demos in this repository, you need Node 20+ and
pnpm (`corepack enable`):

```sh
git clone https://github.com/HermenySantos/live-wire.git
cd live-wire
pnpm install
pnpm check            # typecheck, lint, test
pnpm example:poll     # 25 simulated voters on a live poll
pnpm example:replay   # a client drops, misses events and catches up
pnpm example:qa       # a live Q&A page with a host who approves questions
```

## Example

Define the events once and share the file between server and browser:

```ts
// schema.ts
import { defineEvents } from "@live-wire/core";
import { z } from "zod";

export const events = defineEvents({
  vote: z.object({ option: z.enum(["tabs", "spaces"]) }),
  results: z.object({ counts: z.record(z.string(), z.number()), total: z.number() }),
});
```

Server:

```ts
import { createLiveWireServer } from "@live-wire/server";
import { events } from "./schema";

const server = await createLiveWireServer({ events, port: 8787 });

// Typed: "results" must match its schema, or this does not compile.
server.broadcast("poll:1", "results", { counts: { tabs: 3, spaces: 1 }, total: 4 });
```

Browser:

```ts
import { createLiveWireClient } from "@live-wire/client";
import { events } from "./schema";

const client = createLiveWireClient({ url: "ws://localhost:8787", events });
await client.join("poll:1");

client.on("results", ({ counts, total }, { seq }) => {
  // counts and total are fully typed; seq is the per-room sequence number
  render(counts, total);
});

client.emit("poll:1", "vote", { option: "tabs" });
// client.emit("poll:1", "vote", { option: "both" }); // compile error, and rejected at runtime
```

See [`examples/live-poll`](./examples/live-poll) for a runnable version.

### React

```tsx
import { useLiveEvent, useRoom } from "@live-wire/react";

useRoom(client, "poll:1"); // joined while mounted
useLiveEvent(client, "poll:1", "results", ({ total }) => setTotal(total)); // typed as above
```

There are hooks for the connection status and the moderation queue too. See
[`packages/react`](./packages/react), and [`examples/live-qa`](./examples/live-qa) for a whole app.

### Catching up after a drop

The server keeps each room's last events (1,000 by default). A client that rejoins sends the
last `seq` it saw and gets what it missed, in order, before live events resume. If the gap is
too old, it is told to resync instead of getting a partial replay:

```ts
// Replays everything after savedSeq. Save client.lastSeq("poll:1") and client.epoch("poll:1")
// together: seq starts again at 1 when the server restarts, and the epoch tells the runs apart.
await client.join("poll:1", { sinceSeq: savedSeq, epoch: savedEpoch });

client.onResync(({ roomId, seq }) => {
  // Too much was missed: reload the room's state from your own snapshot (at least as
  // fresh as seq). Live events after seq keep arriving.
});
```

A server restart also ends in a resync, because the room's buffer is gone. The same goes for a
room that stayed empty past its grace period (30 seconds by default).

A client that sees a gap in `seq` on a live connection rejoins on its own, and duplicates
are dropped. See [`examples/replay`](./examples/replay).

### Reconnecting

The client recovers from a dropped connection by itself, and notices within 30 seconds when one has
died without being closed. It retries with jittered exponential
backoff, rejoins every room from its last `seq` and catches up. Show the state in your UI:

```ts
client.onStatus((status) => {
  banner.hidden = status.state === "open";
  if (status.state === "reconnecting") banner.textContent = `Reconnecting (try ${status.attempt})`;
});
```

`emit` throws while offline instead of queueing, so a stale vote is never sent by surprise.

### Slow clients

One phone on bad Wi-Fi must not slow down the room or fill the server's memory. Say per event
what should happen when a connection cannot keep up:

```ts
export const events = defineEvents(
  { chat: chatSchema, results: resultsSchema, reaction: reactionSchema },
  {
    results: { delivery: "latest-wins" }, // only the newest, once the client catches up
    reaction: { delivery: "drop" }, // skipped for that client
    // chat is "must-deliver", the default: disconnect, then reconnect and replay
  },
);
```

A connection is slow once `highWaterMarkBytes` (1 MiB by default) are waiting for it. Clients
that keep up get every event. `server.metrics()` reports queue depth, dropped and coalesced
events, and slow and dead disconnects.

### Who may do what

By default anyone may join any room and send any event. Two server hooks change that. Both can
be async, and only `true` allows:

```ts
const server = await createLiveWireServer({
  events,
  port: 8787,
  // request is the HTTP request that opened the connection: cookies, headers, URL
  onJoin: async ({ request, roomId }) => canWatch(await userOf(request), roomId),
  // checking type narrows data
  onEmit: ({ type, data }) => type === "vote" && pollIsOpen(data.option),
});
```

To take away access that someone already has, call `server.removeMembers`. A refused `join` rejects, and a refused `emit` arrives in `client.onError` as `emit_forbidden`.
A slow check holds up only its own connection, and that connection's events keep their order.
See [who sees what order](./docs/design/0001-architecture.md#ordering-guarantees).

### Moderation

Mark an event as `moderated`, and what the audience sends waits until a moderator approves it.
`onJoin` says who the moderators are:

```ts
export const events = defineEvents(
  { question: z.object({ text: z.string().max(280) }) },
  { question: { moderated: true } },
);

const server = await createLiveWireServer({
  events,
  onJoin: async ({ request }) => ((await userOf(request)).isHost ? "moderator" : true),
  onModeration: (record) => auditLog.write(record), // who sent it, who decided, and when
});
```

A moderator's client keeps the room's queue, also across reconnects and with other moderators
at work:

```ts
client.onPending(({ roomId, items }) => {
  renderQueue(items, {
    onApprove: (id) => client.approve(roomId, id), // now everyone gets it, with the next seq
    onReject: (id) => client.reject(roomId, id),
  });
});
```

Everyone else gets approved questions through `client.on("question", ...)`, in the order they
were approved. Whoever asked one is told what became of it:

```ts
const emitId = client.emit("qa:main", "question", { text });
client.onDecision((answer) => {
  if (answer.emitId === emitId && answer.decision === "rejected") showNotPicked();
});
```

### Several servers

One option lets a room have members on many server processes, with Redis or NATS in between:

```ts
import { redisAdapter } from "@live-wire/redis";

const server = await createLiveWireServer({
  events,
  port: 8787,
  adapter: redisAdapter({ url: "redis://localhost:6379" }),
});
```

Order, replay and moderation work as before, and a client may reconnect to any of the servers. See
[`packages/redis`](./packages/redis) for what happens when Redis fails. With
[`packages/nats`](./packages/nats) a room survives that too, at a higher cost per room.
[Memory, Redis or NATS](./docs/choosing-an-adapter.md) compares them.

### Errors, versions and limits

Refusals arrive as typed codes, so the app can react instead of parsing strings:

```ts
client.onError(({ code, roomId }) => {
  if (code === "too_many_rooms") showRoomLimit(roomId);
  if (code === "unsupported_version") askToReload(); // the page is older than the server
});
```

Client and server agree on a protocol version while connecting, with no extra round trip. The
limits on frame size, emits and joins per second, rooms per connection and room ids are listed in the
[server README](./packages/server#limits).

## Packages

| Package                                  | What it does                                                                                                                          |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| [`@live-wire/core`](./packages/core)     | `defineEvents`, the typed message envelope (`seq`, `roomId`, `ts`), encode and decode with validation                                 |
| [`@live-wire/server`](./packages/server) | Minimal server on [`ws`](https://github.com/websockets/ws): rooms, join and leave, sequenced fan-out, replay buffer, moderation queue |
| [`@live-wire/client`](./packages/client) | Browser client with typed `on` and `emit`, sequence tracking, gap replay, automatic reconnect                                         |
| [`@live-wire/react`](./packages/react)   | React hooks: `useLiveEvent`, `useRoom`, connection status, moderation queue                                                           |
| [`@live-wire/redis`](./packages/redis)   | Adapter that shares rooms between several server processes                                                                            |
| [`@live-wire/nats`](./packages/nats)     | The same with NATS JetStream, which keeps rooms through a restart                                                                     |

## How far it goes

On a 4-core cloud VM, one Node process let in about 4,000 clients per second, held 10,000
connections at 12 KiB each and delivered 25,000 events per second to clients with a p50 of about
1 ms, over loopback. The ceiling was 32,000 to 40,000. See [the load test](./docs/load-test.md) for
what these numbers cover and what they do not. Two processes sharing their rooms through Redis
delivered 70,000 per second. [Scaling live-wire](./docs/scaling.md) says how many servers an event needs,
and when to add Redis or NATS. Run your own numbers with `pnpm loadtest go-live`.

## Wire protocol

Every frame is a versioned JSON envelope. Server events look like this:

```json
{
  "v": 1,
  "kind": "event",
  "roomId": "poll:1",
  "seq": 42,
  "ts": 1793500000000,
  "type": "vote",
  "data": { "option": "tabs" }
}
```

`seq` is assigned by the server, strictly increasing per room until the server restarts or the
room expires. The full design, including ordering, replay, back-pressure and moderation, is in
[ADR 0001](./docs/design/0001-architecture.md), and rooms on several servers are in
[ADR 0002](./docs/design/0002-redis.md) for Redis and [ADR 0003](./docs/design/0003-nats.md) for NATS.

## Roadmap

- [x] Shared Zod schema with `defineEvents`, typed envelope, validated codec
- [x] Rooms with join and leave, per-room sequence numbers, fan-out
- [x] Typed browser client with `on` and `emit`
- [x] Replay from a bounded per-room buffer using `sinceSeq`
- [x] Reconnect with jittered backoff and automatic re-join
- [x] Back-pressure: high-water marks and slow-consumer policy
- [x] Protocol hardening: version negotiation, typed errors, fuzzed codec, documented limits
- [x] Written and tested ordering guarantees, `onJoin` and `onEmit` authorization hooks
- [x] Approve-before-broadcast moderation queue
- [x] Load-test harness and [baseline numbers](./docs/load-test.md) for one Node process
- [x] Redis pub/sub adapter for multiple Node processes
- [x] NATS JetStream adapter, and [a comparison](./docs/choosing-an-adapter.md) of memory, Redis and NATS
- [x] [Scaling write-up](./docs/scaling.md): one server, then Redis, then a broker
- [x] ESM builds of every package, tested as an outside project installs them
- [x] React hooks and a [live Q&A example](./examples/live-qa) with moderation
- [x] First [release](./docs/releasing.md) on npm

Week by week plan: [ROADMAP.md](./ROADMAP.md).

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](./CONTRIBUTING.md).

## License

[MIT](./LICENSE) © 2026 Hermenegildo Santos
