# @live-wire/client

Typed browser client: `join`, `emit`, `on`, sequence tracking, replay and reconnect.

## Connection behavior

- A dropped connection is retried with jittered exponential backoff until `close()`. Every
  joined room is rejoined from its last `seq`, so missed events are replayed in order.
- `client.status` and `client.onStatus` report `connecting`, `open`, `reconnecting` (with
  `attempt` and `delayMs`) and `closed`.
- `join` works offline and is sent when the connection opens. `emit` throws offline: it is
  never queued.
- `reconnect: { baseDelayMs, maxDelayMs }` tunes the delays (1 and 10 seconds by default).
  `reconnect: false` turns retries off.
- In Node, a client that is reconnecting keeps the process alive. Call `close()` when done.
