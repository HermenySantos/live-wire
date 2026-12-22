# Changelog

All `@live-wire/*` packages are released together under one version number. Release dates are on the
[releases page](https://github.com/HermenySantos/live-wire/releases).

Until 1.0, a minor version (0.2.0) may break your code and a patch version (0.1.1) does not. The wire
protocol has its own version, which client and server agree on when they connect. See
[version negotiation](./docs/design/0001-architecture.md#version-negotiation).

## 0.1.0

The first release. Wire protocol version 1.

### What is in it

- **`@live-wire/core`**: `defineEvents` turns Zod schemas into one typed event list for both ends.
  Every frame is validated on receipt, and every refusal has a typed error code.
- **`@live-wire/server`**: rooms with one order of events each, replay of what a client missed,
  delivery policies for slow clients (`must-deliver`, `latest-wins`, `drop`), the `onJoin` and `onEmit`
  authorization hooks, and a moderation queue with an audit callback.
- **`@live-wire/client`**: typed `on` and `emit`, reconnect with jittered backoff, automatic rejoin and
  replay, and a resync signal when too much was missed. No dependencies beyond `core` and `zod`.
- **`@live-wire/react`**: `useLiveEvent`, `useRoom`, `useConnectionStatus` and `usePending`.
- **`@live-wire/redis`** and **`@live-wire/nats`**: rooms with members on several server processes.

### Requirements

- Node 20 or later on the server. The packages are ESM only.
- Zod 4.1 or later, as a peer dependency. React 18 or later for the hooks.
- NATS 2.11 or later, with JetStream, for `@live-wire/nats`.

### Known gaps

- **Nothing limits how fast a client may emit.** One client can fill a room's moderation queue. Limit it
  in `onEmit` if you let strangers send events.
- **There are no heartbeats.** A connection that dies silently is noticed only when the operating system,
  the browser or a proxy gives up on it.
- A sender is not told that a moderator rejected its event.
- A member cannot be removed from a room between joins.
- Redis Cluster is not supported, and `@live-wire/nats` was tested with up to 1,000 rooms at a time.
- Load tests ran on a single machine, without real networks or phones. See
  [Scaling live-wire](./docs/scaling.md).
