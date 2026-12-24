# @live-wire/client

Typed browser client for [live-wire](https://github.com/HermenySantos/live-wire): `join`, `emit`,
`on`, sequence tracking, replay, reconnect and moderation. With React, use it through
[`@live-wire/react`](https://github.com/HermenySantos/live-wire/tree/main/packages/react).

```sh
npm install @live-wire/client @live-wire/core zod
```

```ts
import { createLiveWireClient } from "@live-wire/client";
import { events } from "./schema"; // made with defineEvents, the same as on the server

const client = createLiveWireClient({ url: "wss://example.com/live", events });

client.on("results", ({ total }, { roomId, seq }) => render(total));
await client.join("poll:1");
client.emit("poll:1", "vote", { option: "tabs" }); // checked against the schema
```

Node 20 has no `WebSocket`. Pass one there: `createLiveWireClient({ url, events, WebSocket })`, with
`WebSocket` from `ws`.

## Connection behavior

- A dropped connection is retried with jittered exponential backoff until `close()`. Every
  joined room is rejoined from its last `seq`, so missed events are replayed in order.
- `client.status` and `client.onStatus` report `connecting`, `open`, `reconnecting` (with
  `attempt` and `delayMs`) and `closed`.
- `join` works offline and is sent when the connection opens. `emit` throws offline: it is
  never queued.
- `reconnect: { baseDelayMs, maxDelayMs }` tunes the delays (1 and 10 seconds by default).
  `reconnect: false` turns retries off.
- If the server does not speak the client's protocol version, the client reports
  `unsupported_version` and closes for good. Ask the user to reload the page.
- If the server is silent for 15 seconds, the client asks whether it is still there. After another 15
  without an answer it reconnects. `heartbeatMs` changes both waits. Keep it above the time the server's
  `onJoin` and `onEmit` may take.
- In Node, a client that is reconnecting keeps the process alive. Call `close()` when done.

## Moderation

- `client.onPending(({ roomId, items }) => ...)` gives a moderator the whole queue on every
  change. `client.approve(roomId, id)` and `client.reject(roomId, id)` decide an event.
- `client.pending(roomId)` is that queue at any moment, or undefined if this client is no moderator.
- `client.isModerator(roomId)` says whether the server gave this client the role.
- `client.onDecision(({ roomId, emitId, decision }) => ...)` tells the sender that its event was
  `"approved"` or `"rejected"`. `emitId` is what `emit` returned:

  ```ts
  const emitId = client.emit("qa", "question", { text });
  showAsWaiting(emitId, text);
  client.onDecision(({ emitId, decision }) => showDecision(emitId, decision));
  ```

  There is no answer if this client left the room or reconnected while the event waited, or if the
  server is older than 0.2. Let "waiting for approval" fade out by itself.

## Errors

`client.onError` gets `{ code, message, roomId?, emitId? }`. Switch on `code`; `message` is for logs.
`emitId` says which emit was refused, as `emit` returned it.

- From the server: `not_in_room`, `too_many_rooms`, `join_forbidden`, `emit_forbidden`,
  `rate_limited`, `queue_full`, `moderate_forbidden`, `not_pending`, `unknown_event`, `invalid_payload` and the
  other codes in [ADR 0001](https://github.com/HermenySantos/live-wire/blob/main/docs/design/0001-architecture.md#errors).
- After `join_forbidden` or `too_many_rooms` the client is out of the room and does not ask for
  it again. This can also answer an automatic rejoin, and `join_forbidden` also comes when the server
  removes this client from a room it is in. Call `join` to try again.
- `rate_limited`: the emit was over the server's limit per second and is lost. The connection is fine.
- `frame_too_large`: an emit was over the server's size limit. It is lost, and the client
  reconnects.
- `decode_failed`: a frame from the server could not be read. `reason` says why. With
  `unknown_event`, the server is probably newer than this client.
- `unsupported_version`: see above.

An invalid room id or payload never leaves the client: `join` rejects and `emit` throws with a
`TypeError`.
