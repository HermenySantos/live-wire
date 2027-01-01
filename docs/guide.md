# Guide

What live-wire does beyond the [quick start](../README.md#quick-start), one feature at a time. All options
and their defaults are in the README of each [package](../README.md#packages). The reasons behind the
design are in [ADR 0001](./design/0001-architecture.md).

- [React](#react)
- [Catching up after a drop](#catching-up-after-a-drop)
- [Reconnecting](#reconnecting)
- [Slow clients](#slow-clients)
- [Who may do what](#who-may-do-what)
- [Moderation](#moderation)
- [Several servers](#several-servers)
- [Errors, versions and limits](#errors-versions-and-limits)

## React

```tsx
import { useLiveEvent, useRoom } from "@live-wire/react";

useRoom(client, "poll:1"); // joined while mounted
useLiveEvent(client, "poll:1", "results", ({ total }) => setTotal(total)); // typed as above
```

There are hooks for the connection status and the moderation queue too. See
[`packages/react`](../packages/react), and [`examples/live-qa`](../examples/live-qa) for a whole app.

## Catching up after a drop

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
are dropped. See [`examples/replay`](../examples/replay).

## Reconnecting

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

## Slow clients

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

## Who may do what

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

To take away access that someone already has, for example after a ban, name the user behind a connection
with `identify` and call `server.removePerson("chat:1", userId)`. It works on all servers that share the
room. See [the server README](../packages/server#authorization). A refused `join` rejects, and a refused `emit` arrives in `client.onError` as `emit_forbidden`.
A slow check holds up only its own connection, and that connection's events keep their order.
See [who sees what order](./design/0001-architecture.md#ordering-guarantees).

## Moderation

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

## Several servers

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
[`packages/redis`](../packages/redis) for what happens when Redis fails. With
[`packages/nats`](../packages/nats) a room survives that too, at a higher cost per room.
[Memory, Redis or NATS](./choosing-an-adapter.md) compares them.

## Errors, versions and limits

Refusals arrive as typed codes, so the app can react instead of parsing strings:

```ts
client.onError(({ code, roomId }) => {
  if (code === "too_many_rooms") showRoomLimit(roomId);
  if (code === "unsupported_version") askToReload(); // the page is older than the server
});
```

Client and server agree on a protocol version while connecting, with no extra round trip. The
limits on frame size, emits and joins per second, rooms per connection and room ids are listed in the
[server README](../packages/server#limits).
