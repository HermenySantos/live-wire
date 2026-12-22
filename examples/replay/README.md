# replay example

A client joins a room, drops, misses events while away and rejoins with `sinceSeq`.

1. A short drop: the missed events are still in the server's replay buffer, so they are
   replayed in `seq` order before live events resume.
2. A long drop: more events were missed than the buffer holds, so the client gets
   `replay_unavailable` (surfaced as `onResync`) and no partial replay.
3. A cut connection: the same client reconnects after a jittered delay, rejoins and catches
   up, with no code in the app.

The server's `onRejoin` hook prints each rejoin gap.

```sh
pnpm install
pnpm example:replay
```
