# @live-wire/nats

Run [`@live-wire/server`](https://github.com/HermenySantos/live-wire/tree/main/packages/server) in several processes, with rooms kept in
[NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). A room can have members on all of
them, with one order of events, one history and one moderation queue, and it survives a restart of
NATS.

```sh
npm install @live-wire/nats @live-wire/server @live-wire/core zod
```

```ts
import { natsAdapter } from "@live-wire/nats";
import { createLiveWireServer } from "@live-wire/server";

const server = await createLiveWireServer({
  events,
  port: 8787,
  adapter: natsAdapter({ servers: "nats://localhost:4222" }),
  onAdapterError: (error) => log.error(error),
});
```

NATS has to be 2.11 or later, started with JetStream (`nats-server -js`). Not sure whether you want this
or [`@live-wire/redis`](https://github.com/HermenySantos/live-wire/tree/main/packages/redis)? See [Memory, Redis or NATS](https://github.com/HermenySantos/live-wire/blob/main/docs/choosing-an-adapter.md).

## Options

| option         | default     |                                                                                     |
| -------------- | ----------- | ----------------------------------------------------------------------------------- |
| `servers`      | required    | one address, or several of the same cluster                                         |
| `connection`   |             | `user`, `pass`, `token`, `tls`, `authenticator` and `name`, for the NATS client     |
| `prefix`       | `live-wire` | starts every stream name and subject; one per application. Letters, digits, hyphens |
| `storage`      | `file`      | `memory` saves the disk, and rooms are lost when NATS restarts                      |
| `replicas`     | 1           | copies of each room in a NATS cluster. 3 survive the loss of a node                 |
| `renewEveryMs` | 10,000      | how often rooms are kept alive and checked for missed events                        |

## Good to know

- **Every room is a stream.** Tested with 1,000 rooms at a time. For many thousands, measure first.
- The server starts when it has reached NATS, and keeps trying until then. It fails to start if JetStream is
  off, or if the prefix was used before with another `storage` or `replicas`.
- While NATS is away, clients stay connected but no events flow. Emits are answered with
  `unavailable`, `broadcast` rejects and joins wait. Everything resumes by itself.
- `broadcast` reaches a room's members on every server. `roomSize()` and `metrics()` count this
  server only.
- `removePerson` and the limits of `limitBy` work across servers. The names that `limitBy` and `identify` give
  go through NATS, and those of removed people stay there for a day, so use ids and not session tokens.
- In `onModeration`, `submittedBy` is undefined if the sender is on another server. Join the records
  by `id`: the `submitted` one always has it.
- Streams of expired rooms are deleted within about two minutes, by any server that is running.

The design, and what happens when NATS loses data, are in [ADR 0003](https://github.com/HermenySantos/live-wire/blob/main/docs/design/0003-nats.md).

## Tests

They start and crash a real `nats-server`, which has to be on the PATH (`brew install nats-server`, or
a [release](https://github.com/nats-io/nats-server/releases)). Without it they are skipped, except
in CI.
