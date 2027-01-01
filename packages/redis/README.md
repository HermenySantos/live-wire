# @live-wire/redis

Run [`@live-wire/server`](https://github.com/HermenySantos/live-wire/tree/main/packages/server) in several processes. A room can have members on all of them,
with one order of events, one replay buffer and one moderation queue.

```sh
npm install @live-wire/redis @live-wire/server @live-wire/core zod
```

```ts
import { redisAdapter } from "@live-wire/redis";
import { createLiveWireServer } from "@live-wire/server";

const server = await createLiveWireServer({
  events,
  port: 8787,
  adapter: redisAdapter({ url: "redis://localhost:6379" }),
  onAdapterError: (error) => log.error(error),
});
```

Start it as often as you like, with the same options each time, behind any load balancer. Sticky
sessions are not needed: a client that reconnects to another server gets what it missed there.

## Options

| option         | default     |                                                                       |
| -------------- | ----------- | --------------------------------------------------------------------- |
| `url`          | required    | `redis://` or, for TLS, `rediss://`, with user and password if needed |
| `prefix`       | `live-wire` | starts every key and channel; one per application                     |
| `renewEveryMs` | 10,000      | how often rooms are kept alive and checked for missed events          |

## Good to know

- The server starts when it has reached Redis, and keeps trying until then.
- While Redis is away, clients stay connected but no events flow. Emits are answered with
  `unavailable`, `broadcast` rejects and joins wait. Everything resumes by itself.
- `broadcast` reaches a room's members on every server. `roomSize()` and `metrics()` count this
  server only.
- `removePerson` and the limits of `limitBy` work across servers. The names that `limitBy` and `identify` give
  go through Redis, and those of removed people stay there for a day, so use ids and not session tokens.
- In `onModeration`, `submittedBy` is undefined if the sender is on another server. Join the records
  by `id`: the `submitted` one always has it.
- Set `maxmemory-policy noeviction`, and turn snapshots off (`save ""`) if this Redis has no other use.
- Redis Cluster is not supported yet.

The design, what happens when Redis loses data, and the limits are in
[ADR 0002](https://github.com/HermenySantos/live-wire/blob/main/docs/design/0002-redis.md). Numbers are in
[the load test](https://github.com/HermenySantos/live-wire/blob/main/docs/load-test.md#several-processes-with-redis).

## Tests

They start and crash a real `redis-server`, which has to be installed (`brew install redis` or
`apt install redis-server`). Without it they are skipped, except in CI.
