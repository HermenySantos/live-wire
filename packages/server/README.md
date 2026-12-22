# @live-wire/server

Minimal typed WebSocket server on `ws`: rooms, join and leave, per-room sequenced fan-out,
replay on rejoin and back-pressure.
See the [root README](../../README.md).

## Limits

| limit                | default | option                  | over the limit                   |
| -------------------- | ------- | ----------------------- | -------------------------------- |
| incoming frame       | 64 KiB  | `maxPayloadBytes`       | connection closed with code 1009 |
| rooms per connection | 32      | `maxRoomsPerConnection` | `too_many_rooms` error           |
| waiting to be sent   | 1 MiB   | `highWaterMarkBytes`    | the event's `delivery` policy    |

Fixed by the protocol: a room id is 1 to 128 characters from `A-Z a-z 0-9 _ . : -`, an event
name is 1 to 64 characters, and a payload nests at most 64 arrays and objects.

## Slow connections

- `highWaterMarkBytes` (default 1 MiB) is how much may wait for one connection. Above it, each
  event's `delivery` policy applies. Keep it above the largest burst you send in one go.
- A connection too slow for a `must-deliver` event is closed with code 4008
  (`CLOSE_SLOW_CONSUMER`). The live-wire client reconnects and replays by itself.
- `server.metrics()` returns `connections`, `slowConnections`, `bufferedBytes`,
  `maxBufferedBytes`, `dropped`, `coalesced` and `slowDisconnects`.
