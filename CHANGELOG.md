# Changelog

All `@live-wire/*` packages are released together under one version number. Release dates are on the
[releases page](https://github.com/HermenySantos/live-wire/releases).

Until 1.0, a minor version (0.2.0) may break your code and a patch version (0.1.1) does not. The wire
protocol has its own version, which client and server agree on when they connect. See
[version negotiation](./docs/design/0001-architecture.md#version-negotiation).

## 0.3.0 (not released yet)

### Added

- **`server.removePerson(roomId, person)`** takes a person out of a room on every server that shares it through
  Redis or NATS, for example after a ban. The new option `identify` names the person behind a connection. A server
  that has lost its connection to Redis or NATS at that moment removes them when it is back. `removeMembers`
  still works on one server.

### Changed

- **`limitBy` counts across servers** that share Redis or NATS. They tell each other ten times per second what
  each person emitted, so no emit waits for it. Somebody who uses several servers within the same moment can
  still get up to the limit through on each, and is then refused until the average is right again. See
  [ADR 0004](./docs/design/0004-people-across-servers.md).
- **Breaking for adapters of your own:** `Adapter` has a new required property `peers`. Set it to `undefined` if
  your adapter never connects several servers.

### Compatibility

The wire protocol is still version 1. Servers of 0.2 and 0.3 can share one Redis or NATS, but those of 0.2
do not hear of `removePerson` and count emits for themselves. Update all of them before you rely on it.

### Known gaps

- `removePerson` is for one room. Call it for each room that the person may be in.
- Redis Cluster is not supported, and `@live-wire/nats` was tested with up to 1,000 rooms at a time.
- Load tests ran on a single machine, without real networks or phones. See
  [Scaling live-wire](./docs/scaling.md).

## 0.2.0

### Added

- **Senders hear what a moderator decided.** `client.emit` now returns an id, and `client.onDecision` says
  whether that event was approved or rejected. `client.onError` names the refused emit with the same id.
  A sender that left the room or reconnected in the meantime is not told.
- **`server.removeMembers(roomId, matches)`** takes members out of a room at once, for example after a ban.
  They get `join_forbidden`, which 0.1 clients understand too. It works on one server, so with
  several call it on each.
- **Limits on emits per person and per event.** `limitBy` names the person behind a connection, and all of
  that person's connections share one limit, also after a reconnect. `maxEmitsPerMinute` sets a stricter
  limit for some events, such as `{ question: 3 }`. Use both if strangers can send moderated events.
- **Limits on joins and invalid frames.** A connection may make 10 joins and send 10 invalid frames per
  second (`maxJoinsPerSecond`, `maxInvalidFramesPerSecond`). Over that, the server makes it wait and
  refuses nothing. A client can still join `maxRoomsPerConnection` rooms at once, so reconnecting is as fast
  as before. `server.metrics()` counts the waits as `throttled`.

### Changed

- `RoomListener.onResolved` gets the decision as a second argument, and `RoomState.resolve` takes one. If you
  wrote your own adapter, it still compiles and works, but senders are not told until you pass it.

### Fixed

- **`@live-wire/nats` no longer looks up the room for every event** that a server sends to a room without
  having members in it. Those events cost two round trips to NATS and now cost one. In our test, throughput went from
  about 25,000 to between 54,000 and 61,000 events per second on the same machine.

### Compatibility

The wire protocol is still version 1. Clients and servers of 0.1 and 0.2 work together, also on one Redis or
NATS. What is new needs 0.2 on both ends.

### Known gaps

- `limitBy` and `removeMembers` work on one server at a time.
- Redis Cluster is not supported, and `@live-wire/nats` was tested with up to 1,000 rooms at a time.
- Load tests ran on a single machine, without real networks or phones. See
  [Scaling live-wire](./docs/scaling.md).

## 0.1.0

The first release. Wire protocol version 1.

### What is in it

- **`@live-wire/core`**: `defineEvents` turns Zod schemas into one typed event list for both ends.
  Every frame is validated on receipt, and every refusal has a typed error code.
- **`@live-wire/server`**: rooms with one order of events each, replay of what a client missed,
  delivery policies for slow clients (`must-deliver`, `latest-wins`, `drop`), the `onJoin` and `onEmit`
  authorization hooks, a moderation queue with an audit callback, a limit on how many events a
  connection may emit per second, and heartbeats that drop dead connections.
- **`@live-wire/client`**: typed `on` and `emit`, reconnect with jittered backoff, automatic rejoin and
  replay, a resync signal when too much was missed, and heartbeats that replace a dead
  connection. No dependencies beyond `core` and `zod`.
- **`@live-wire/react`**: `useLiveEvent`, `useRoom`, `useConnectionStatus` and `usePending`.
- **`@live-wire/redis`** and **`@live-wire/nats`**: rooms with members on several server processes.

### Requirements

- Node 20 or later on the server. The packages are ESM only.
- Zod 4.1 or later, as a peer dependency. React 18 or later for the hooks.
- NATS 2.11 or later, with JetStream, for `@live-wire/nats`.

### Known gaps

- **The emit limit is per connection**, not per person, and is the same for every event. At the default of
  20 per second, one connection can still fill a room's moderation queue in 50 seconds. If you let
  strangers send moderated events, also limit them per user in `onEmit`.
- Joins and invalid frames are not limited. They reach no other client, but cost the server CPU time.
- A sender is not told that a moderator rejected its event.
- A member cannot be removed from a room between joins.
- Redis Cluster is not supported, and `@live-wire/nats` was tested with up to 1,000 rooms at a time.
- Load tests ran on a single machine, without real networks or phones. See
  [Scaling live-wire](./docs/scaling.md).
