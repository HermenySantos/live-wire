# @live-wire/react

React hooks for [live-wire](https://github.com/HermenySantos/live-wire). Event names and payloads are
typed by your schema. Works with React 18 and 19.

```sh
npm install @live-wire/react @live-wire/client @live-wire/core zod
```

```tsx
import { createLiveWireClient } from "@live-wire/client";
import { useConnectionStatus, useLiveEvent, useRoom } from "@live-wire/react";
import { useState } from "react";
import { events } from "./schema";

const client = createLiveWireClient({ url: "wss://example.com/live", events });

function Poll() {
  const [total, setTotal] = useState(0);
  const room = useRoom(client, "poll:1");
  const { state } = useConnectionStatus(client);
  // data is typed by the schema of "results"
  useLiveEvent(client, "poll:1", "results", (data) => setTotal(data.total));

  if (room.state === "failed") return <p>{room.error.message}</p>;
  return (
    <p>
      {total} votes {state === "reconnecting" && "(reconnecting)"}
    </p>
  );
}
```

[`examples/live-qa`](https://github.com/HermenySantos/live-wire/tree/main/examples/live-qa) is a
complete app.

## Hooks

| hook                                          | what it does                                                                       |
| --------------------------------------------- | ---------------------------------------------------------------------------------- |
| `useRoom(client, roomId, options?)`           | In the room while mounted. Returns `joining`, `joined` or `failed` with an `error` |
| `useLiveEvent(client, roomId, type, handler)` | Calls the newest `handler` for each event of one type in one room                  |
| `useConnectionStatus(client)`                 | `connecting`, `open`, `reconnecting` or `closed`, and renders when it changes      |
| `usePending(client, roomId)`                  | The moderation queue, or `undefined` if this client is not a moderator of the room |

Send with `client.emit`, and decide with `client.approve` and `client.reject`.

## Good to know

- **Create the client outside your components.** One made during a render is made again on others.
- **`useLiveEvent` does not join the room.** Use `useRoom` too, once or in every component that needs
  the room: it is joined once, and left when the last one unmounts. Do not mix it with your own
  `client.join` and `client.leave` for the same room.
- **It hears events from when it is mounted.** To show what happened before, load a snapshot, or join with
  `useRoom(client, roomId, { sinceSeq: 0 })` to replay the events the server still has. Put it in a
  component that mounts together with the listeners, because a room is only replayed when joined.
- Handle `client.onResync` in an effect if you keep a list of events: the server could not replay all
  of them.
- Every event calls your handler. For many per second, collect them and set state once per frame.
- `usePending` renders at most about 60 times per second, however fast the queue changes.
- After `failed`, mount the component again to retry, for example with a new `key`.
- On a server the hooks render as `joining` and `connecting`, and do not join anything. Create the client
  only in the browser: Node 20 has no `WebSocket`.
