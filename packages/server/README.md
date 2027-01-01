# @live-wire/server

Typed WebSocket server for [live-wire](https://github.com/HermenySantos/live-wire), on `ws`: rooms,
ordered events, replay on rejoin, back-pressure, authorization hooks and a moderation queue.

```sh
npm install @live-wire/server @live-wire/core zod
```

```ts
import { createLiveWireServer } from "@live-wire/server";
import { events } from "./schema"; // made with defineEvents, the same as in the browser

const server = await createLiveWireServer({
  events,
  port: 8787, // or server: yourHttpServer, with path: "/live"
  onJoin: ({ request, roomId }) => mayWatch(request, roomId),
  onEmit: ({ type }) => type === "vote", // clients may vote, but not announce results
});

await server.broadcast("poll:1", "results", { total: 4 });
```

Without `onJoin` and `onEmit`, anyone may join any room and send any event.

## Limits

| limit                | default       | option                      | over the limit                   |
| -------------------- | ------------- | --------------------------- | -------------------------------- |
| incoming frame       | 64 KiB        | `maxPayloadBytes`           | connection closed with code 1009 |
| rooms per connection | 32            | `maxRoomsPerConnection`     | `too_many_rooms` error           |
| emits per connection | 20 per second | `maxEmitsPerSecond`         | `rate_limited` error             |
| emits of one event   | none          | `maxEmitsPerMinute`         | `rate_limited` error             |
| joins per connection | 10 per second | `maxJoinsPerSecond`         | the connection waits             |
| invalid frames       | 10 per second | `maxInvalidFramesPerSecond` | the connection waits             |
| waiting to be sent   | 1 MiB         | `highWaterMarkBytes`        | the event's `delivery` policy    |
| waiting for approval | 1,000         | `maxPendingPerRoom`         | `queue_full` error               |

Fixed by the protocol: a room id is 1 to 128 characters from `A-Z a-z 0-9 _ . : -`, an event
name is 1 to 64 characters, and a payload nests at most 64 arrays and objects.

After a quiet second a connection may send its 20 emits at once. Raise the limit for things like
shared cursors.

**If strangers can send moderated events, limit them further.** At 20 per second, one connection fills the
queue in 50 seconds, and one person can open many connections:

```ts
const server = await createLiveWireServer({
  events,
  maxEmitsPerMinute: { question: 3 }, // three at once, then one every 20 seconds
  limitBy: (request) => userIds.get(request), // one limit for all connections of a user
  onJoin: async ({ request }) => {
    const user = await loadUser(request.headers.cookie);
    if (user) userIds.set(request, user.id); // a WeakMap<IncomingMessage, string>
    return user !== undefined;
  },
});
```

`limitBy` runs for every emit and cannot be async. A connection without a name has its own limits.
Servers that share rooms through Redis or NATS tell each other ten times per second what each name has used.
Somebody who uses several servers in the same moment can use the limit on each, and then has to wait
until the average is right again.

A join over its limit is not lost. The server reads nothing more from that connection until it is due.
A new connection may join `maxRoomsPerConnection` rooms at once, so a reconnect is not held up.

The limits on joins and invalid frames are per connection. They do not stop somebody who opens thousands of connections: limit
those per address in your proxy.

## Authorization

- `onJoin({ request, roomId })` and `onEmit({ request, roomId, type, data })` answer `true` to
  allow. They may be async. Without them, everything is allowed.
- `onJoin` runs again on every rejoin after a drop or a gap. A refused member leaves the room.
- `server.removePerson(roomId, person)` takes somebody out at once, for example after a ban, on every server
  that shares the room. The option `identify` names the person behind a connection, and like `limitBy` it
  cannot be async. Change what `onJoin` answers first, because that is what keeps them out:

  ```ts
  // option: identify: (request) => userIds.get(request)
  await bans.add(userId); // where onJoin looks, on every server
  await server.removePerson("chat:1", userId);
  ```

  A server that is cut off from Redis or NATS removes them when it is back. If the call rejects, this server could
  not tell the others, so call it again.
- `server.removeMembers(roomId, (request) => ...)` picks members with a function, on this server only. It
  returns how many connections it removed.
- `onEmit` runs on every emit, so look a user up once and keep the result:

  ```ts
  const users = new WeakMap<IncomingMessage, Promise<User>>();
  function userOf(request: IncomingMessage): Promise<User> {
    let user = users.get(request);
    if (!user) {
      user = loadUser(request.headers.cookie);
      users.set(request, user);
    }
    return user;
  }
  ```

- A hook that throws refuses, and the error goes to `onHookError` (`console.error` by default).
- A connection's later frames wait for a pending hook. Give slow lookups a timeout.
- `server.broadcast` does not ask `onEmit`.

## Moderation

- Emits of an event marked `moderated` wait in the room's queue. `onJoin` answers `"moderator"`
  to let a client see and decide it. Without `onJoin`, a server with moderated events throws at
  startup.
- `onEmit` runs first, so moderators only see what it allows. `server.broadcast` skips the queue.
- The sender hears what was decided, through `client.onDecision`, if it is still connected.
- `onModeration(record)` is called with `action` `"submitted"`, `"approved"` or `"rejected"`,
  the event, `submittedBy` and `decidedBy` (requests, as in `userOf` above). Store it yourself.
- The queue is in memory, unless you use an adapter. It is lost on a restart, and when a room stays empty past
  `roomGraceMs`. Keep a moderator or a screen in the room.

## Many clients at once

Node lets the kernel queue 511 new connections. When thousands arrive in the same second, the rest
are dropped and try again a second later. Raise the limit with your own HTTP server:

```ts
const http = createServer();
http.listen({ port: 8787, backlog: 4096 });
const server = await createLiveWireServer({ events, server: http });
```

`replayBufferSize` (default 1,000) should be at least the events per second in a room, times the
longest outage to cover in seconds plus 10. See [the load test](https://github.com/HermenySantos/live-wire/blob/main/docs/load-test.md).

## Several servers

- `adapter` says where rooms keep their order, replay buffer and queue. The default is this process.
  [`@live-wire/redis`](https://github.com/HermenySantos/live-wire/tree/main/packages/redis) and [`@live-wire/nats`](https://github.com/HermenySantos/live-wire/tree/main/packages/nats) share them between servers.
- `broadcast` returns a promise of the event's seq. It resolves with 0 if the room does not exist. If
  the adapter fails, it rejects and `onAdapterError` is called, so you may leave it unawaited.
- `Adapter` is an interface that you can implement. `test/adapter-contract.ts` tests what the server
  relies on.

## Slow connections

- `highWaterMarkBytes` (default 1 MiB) is how much may wait for one connection. Above it, each
  event's `delivery` policy applies. Keep it above the largest burst you send in one go.
- A connection too slow for a `must-deliver` event is closed with code 4008
  (`CLOSE_SLOW_CONSUMER`). The live-wire client reconnects and replays by itself.
- `server.metrics()` returns `connections`, `slowConnections`, `bufferedBytes`,
  `maxBufferedBytes`, `dropped`, `coalesced`, `slowDisconnects`, `deadDisconnects` and
  `throttled` (joins and invalid frames that had to wait).

## Dead connections

The server pings every connection every 30 seconds (`heartbeatMs`) and drops one that stays silent
until the next ping, for example a phone that lost its signal. Browsers and `ws` answer by themselves.
If a proxy closes idle connections, keep `heartbeatMs` below its timeout.
