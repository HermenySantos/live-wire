# live-qa example

A Q&A page for a talk. The audience asks, the host approves or rejects, and approved questions appear
on every screen at once.

```sh
pnpm example:qa
```

It prints two links. Open the host link in one window and the audience link in another, or on a phone
in the same network with your computer's address instead of `localhost`.

- `src/schema.ts`: `question` is `moderated`, so it waits for the host.
- `src/server.ts`: `onJoin` makes the host a moderator, and `onEmit` lets only the host mark questions
  as answered. The page and its WebSocket share one port.
- `src/page.tsx`: `useRoom`, `useLiveEvent`, `usePending` and `useConnectionStatus` from
  [`@live-wire/react`](../../packages/react).

Late visitors see earlier questions because the page joins with `sinceSeq: 0`, which replays what the
server still has.

**Not for production as it is.** The host is whoever has the link, so use a real login. Questions are only
in the server's memory (the last 1,000 events), so store them if they matter. Nothing stops one visitor
from filling the queue.
