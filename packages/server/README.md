# @live-wire/server

Minimal typed WebSocket server on `ws`: rooms, join and leave, per-room sequenced fan-out,
replay on rejoin and back-pressure.
See the [root README](../../README.md).

## Slow connections

- `highWaterMarkBytes` (default 1 MiB) is how much may wait for one connection. Above it, each
  event's `delivery` policy applies. Keep it above the largest burst you send in one go.
- A connection too slow for a `must-deliver` event is closed with code 4008
  (`CLOSE_SLOW_CONSUMER`). The live-wire client reconnects and replays by itself.
- `server.metrics()` returns `connections`, `slowConnections`, `bufferedBytes`,
  `maxBufferedBytes`, `dropped`, `coalesced` and `slowDisconnects`.
