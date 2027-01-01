# live-wire

[![CI](https://github.com/HermenySantos/live-wire/actions/workflows/ci.yml/badge.svg)](https://github.com/HermenySantos/live-wire/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/@live-wire/server?label=npm)](https://www.npmjs.com/org/live-wire)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

**Type-safe real-time events for live experiences.** Define every WebSocket event once with
Zod. The server and the browser both get full type safety and runtime validation, with no
hand-written message types and no drift between the two ends of the wire.

It is made for live events: a keynote, a product launch, a classroom quiz. Everyone connects in the same
minute, networks are flaky, and you cannot ask the audience to refresh.

- **One schema for both ends.** Types come from it, and every frame is validated against it.
- **Missed events come back.** Each event has a number in its room. A client that drops reconnects by
  itself and gets what it missed, in order, or is told to reload if that is too much.
- **Slow clients do not slow down the room.** You choose per event: skip it, send only the newest, or
  disconnect and replay.
- **Moderation is built in.** Events can wait for a moderator before the audience sees them.
- **One server or several.** Rooms can span processes through Redis or NATS JetStream, with the same
  application code.

> **Status: early.** The packages are [on npm](https://www.npmjs.com/org/live-wire). No real event has run on
> them so far, and APIs may change between 0.x versions. The [changelog](./CHANGELOG.md) says what each
> version adds and what is missing.

[Quick start](#quick-start) · [Guide](./docs/guide.md) · [Packages](#packages) ·
[Several servers](#several-servers) · [Performance](#performance) · [How it works](#how-it-works) ·
[Documentation](#documentation)

## Quick start

```sh
npm install @live-wire/server @live-wire/core zod   # on the server, Node 20+
npm install @live-wire/client @live-wire/core zod   # in the browser app
```

**1. Define the events once**, in a file that server and browser share:

```ts
// schema.ts
import { defineEvents } from "@live-wire/core";
import { z } from "zod";

export const events = defineEvents({
  vote: z.object({ option: z.enum(["tabs", "spaces"]) }),
  results: z.object({ counts: z.record(z.string(), z.number()), total: z.number() }),
});
```

**2. Start a server:**

```ts
import { createLiveWireServer } from "@live-wire/server";
import { events } from "./schema";

const server = await createLiveWireServer({ events, port: 8787 });

// Typed: "results" must match its schema, or this does not compile.
server.broadcast("poll:1", "results", { counts: { tabs: 3, spaces: 1 }, total: 4 });
```

**3. Join from the browser:**

```ts
import { createLiveWireClient } from "@live-wire/client";
import { events } from "./schema";

const client = createLiveWireClient({ url: "ws://localhost:8787", events });
await client.join("poll:1");

client.on("results", ({ counts, total }, { seq }) => {
  // counts and total are fully typed; seq is the per-room sequence number
  render(counts, total);
});

client.emit("poll:1", "vote", { option: "tabs" });
// client.emit("poll:1", "vote", { option: "both" }); // compile error, and rejected at runtime
```

By default anyone may join any room and send any event. Add [`onJoin` and `onEmit`](./docs/guide.md#who-may-do-what)
before you put it on the internet.

## Examples

```sh
git clone https://github.com/HermenySantos/live-wire.git
cd live-wire
corepack enable && pnpm install
```

| run                   | what you see                                                                  |
| --------------------- | ----------------------------------------------------------------------------- |
| `pnpm example:poll`   | [25 simulated voters](./examples/live-poll) on a live poll                    |
| `pnpm example:replay` | [a client](./examples/replay) that drops, misses events and catches up        |
| `pnpm example:qa`     | [a live Q&A page](./examples/live-qa) in React, whose host approves questions |

## Packages

| Package                                  | What it does                                                                                                                          |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| [`@live-wire/core`](./packages/core)     | `defineEvents`, the typed message envelope (`seq`, `roomId`, `ts`), encode and decode with validation                                 |
| [`@live-wire/server`](./packages/server) | Minimal server on [`ws`](https://github.com/websockets/ws): rooms, join and leave, sequenced fan-out, replay buffer, moderation queue |
| [`@live-wire/client`](./packages/client) | Browser client with typed `on` and `emit`, sequence tracking, gap replay, automatic reconnect                                         |
| [`@live-wire/react`](./packages/react)   | React hooks: `useLiveEvent`, `useRoom`, connection status, moderation queue                                                           |
| [`@live-wire/redis`](./packages/redis)   | Adapter that shares rooms between several server processes                                                                            |
| [`@live-wire/nats`](./packages/nats)     | The same with NATS JetStream, which keeps rooms through a restart                                                                     |

## Several servers

One option lets a room have members on many server processes:

```ts
import { natsAdapter } from "@live-wire/nats"; // or redisAdapter from "@live-wire/redis"

const server = await createLiveWireServer({
  events,
  port: 8787,
  adapter: natsAdapter({ servers: "nats://localhost:4222" }),
});
```

Order, replay and moderation work as before, and a client may reconnect to any of the servers.

|                       | choose it when                                                    | how a room gets its order                            |
| --------------------- | ----------------------------------------------------------------- | ---------------------------------------------------- |
| memory (default)      | one process is enough                                             | the process counts                                   |
| Redis                 | one process is not enough                                         | a script counts, stores and publishes in one step    |
| NATS JetStream, 2.11+ | rooms must survive a crash of the broker, or you run NATS already | each room is a stream, and its sequence is the order |

[Memory, Redis or NATS](./docs/choosing-an-adapter.md) compares them, with numbers and the exact test setup.

## Performance

A **delivery** is one event sent to one client. On cloud VMs with 4 cores, which servers, broker and
simulated clients shared over loopback:

|                                               |                                                                                         |
| --------------------------------------------- | --------------------------------------------------------------------------------------- |
| one server, deliveries per second             | plan for 25,000 (p50 about 1 ms). The ceiling was 30,000 to 50,000, depending on the VM |
| one server, new clients per second            | about 4,000                                                                             |
| one server, open connections                  | 10,000 tested, at 12 KiB each                                                           |
| two servers with Redis, deliveries per second | 70,000                                                                                  |

There was no real network, no TLS and no phone in these tests, so they show what live-wire costs and not what
your event will see. They are not benchmarks of Redis or NATS either. [Scaling live-wire](./docs/scaling.md) says how
many servers you need, and [the load test](./docs/load-test.md) has the method and all results. Measure
on your own machine with `pnpm loadtest go-live`.

## How it works

Every frame is a versioned JSON envelope. Server events look like this:

```json
{
  "v": 1,
  "kind": "event",
  "roomId": "poll:1",
  "seq": 42,
  "ts": 1793500000000,
  "type": "vote",
  "data": { "option": "tabs" }
}
```

- **`seq` is the order.** It goes up by one per event in a room, whichever server the event came from.
  A gap tells the client that it missed something.
- **An epoch names each run of a room.** If a room is lost and starts again at 1, clients notice and reload
  instead of mixing two histories.
- **A room keeps its last 1,000 events** by default. A client that rejoins sends its last `seq` and gets the rest.

[ADR 0001](./docs/design/0001-architecture.md) has the whole design, with the
[ordering guarantees](./docs/design/0001-architecture.md#ordering-guarantees).

## Documentation

| read this                                               | for                                                             |
| ------------------------------------------------------- | --------------------------------------------------------------- |
| [Guide](./docs/guide.md)                                | each feature with code: React, replay, slow clients, moderation |
| [Memory, Redis or NATS](./docs/choosing-an-adapter.md)  | which adapter to use, and how they were measured                |
| [Scaling live-wire](./docs/scaling.md)                  | how many servers an event needs                                 |
| [Load test](./docs/load-test.md)                        | results for one server and for several with Redis               |
| [ADR 0001](./docs/design/0001-architecture.md)          | protocol, ordering, replay, back-pressure, moderation           |
| [ADR 0002](./docs/design/0002-redis.md)                 | rooms on several servers with Redis                             |
| [ADR 0003](./docs/design/0003-nats.md)                  | rooms on several servers with NATS JetStream                    |
| [ADR 0004](./docs/design/0004-people-across-servers.md) | limits and bans that work on all servers                        |
| [Changelog](./CHANGELOG.md), [Roadmap](./ROADMAP.md)    | what is in each version, and the plan it was built to           |

## Contributing

Issues and pull requests are welcome. `pnpm check` runs the type check, lint and tests. See
[CONTRIBUTING.md](./CONTRIBUTING.md).

## License

[MIT](./LICENSE) © 2026 Hermenegildo Santos
