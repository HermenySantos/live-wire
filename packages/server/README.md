# @live-wire/server

Minimal typed WebSocket server on `ws`: rooms, join and leave, per-room sequenced fan-out,
replay on rejoin, back-pressure and authorization hooks.
See the [root README](../../README.md).

## Limits

| limit                | default | option                  | over the limit                   |
| -------------------- | ------- | ----------------------- | -------------------------------- |
| incoming frame       | 64 KiB  | `maxPayloadBytes`       | connection closed with code 1009 |
| rooms per connection | 32      | `maxRoomsPerConnection` | `too_many_rooms` error           |
| waiting to be sent   | 1 MiB   | `highWaterMarkBytes`    | the event's `delivery` policy    |

Fixed by the protocol: a room id is 1 to 128 characters from `A-Z a-z 0-9 _ . : -`, an event
name is 1 to 64 characters, and a payload nests at most 64 arrays and objects.

## Authorization

- `onJoin({ request, roomId })` and `onEmit({ request, roomId, type, data })` answer `true` to
  allow. They may be async. Without them, everything is allowed.
- `onJoin` runs again on every rejoin after a drop or a gap. A refused member leaves the room.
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

## Slow connections

- `highWaterMarkBytes` (default 1 MiB) is how much may wait for one connection. Above it, each
  event's `delivery` policy applies. Keep it above the largest burst you send in one go.
- A connection too slow for a `must-deliver` event is closed with code 4008
  (`CLOSE_SLOW_CONSUMER`). The live-wire client reconnects and replays by itself.
- `server.metrics()` returns `connections`, `slowConnections`, `bufferedBytes`,
  `maxBufferedBytes`, `dropped`, `coalesced` and `slowDisconnects`.
