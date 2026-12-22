# ADR 0002: Rooms on several servers with Redis

- **Status:** Accepted
- **Date:** 22 December 2026
- **Builds on:** [ADR 0001](./0001-architecture.md), stage 2 of the scaling path

## Context

One process sends at most 32,000 to 40,000 events per second to clients in the first
[load test](../load-test.md), and nearly all of its time goes into writing to sockets. More
processes are the way to more sockets. Until now `seq`, the epoch, the replay buffer, the grace
period and the moderation queue all lived in one process, so each of them needs an answer to "who
decides, if there are several?".

## Decision

### Redis gives out the `seq`

One Lua script takes the next `seq`, stores the event for replay and publishes it. Redis runs a
script without anything in between, so it is the single writer that ADR 0001 asks for, and the order
of the `seq` is also the order in which every server hears of the events.

The alternative was an owner per room: `roomId` is hashed to one of the servers, and that server
does the counting.

|                                  | script in Redis (chosen)        | owner per room                              |
| -------------------------------- | ------------------------------- | ------------------------------------------- |
| who does what when a server dies | nothing to do                   | find out, pick a new owner, fetch its state |
| two owners at once               | not possible                    | needs leases and fencing                    |
| servers added or removed         | nothing to do                   | rooms move while they are live              |
| an event on its way              | once to Redis, once back        | the same, plus a hop to the owner           |
| what limits all rooms together   | one Redis core: 72,000 events/s | Redis pub/sub, which is far cheaper         |

An owner makes sense when Redis is the bottleneck. In the load test one event cost Redis 12 to 13
microseconds when it was busy, where a bare `PUBLISH` took less than 1 in `redis-benchmark`. So an
owner would raise Redis' limit by a lot. But the servers need about 20 microseconds for each client that an event
goes to. With 50 clients per room, Redis at its limit could feed 3.6 million deliveries per second,
which takes around 70 servers. Below that, the owner's problems would be the price for a limit that
nobody reaches.

A plain `INCR` followed by `PUBLISH` was not an option. Two servers could get 5 and 6, and publish
6 first.

### What is where

For a room `r`, with the default prefix:

| key                    | type    | content                                                         |
| ---------------------- | ------- | --------------------------------------------------------------- |
| `live-wire:{r}`        | hash    | `epoch`, `seq` and `rev`. The room exists as long as this does. |
| `live-wire:{r}:events` | list    | the last `replayBufferSize` events                              |
| `live-wire:{r}:queue`  | hash    | the moderation queue                                            |
| `live-wire:{r}`        | channel | every change                                                    |

Each server keeps a **mirror** of the rooms that it has members in: the replay buffer and the
queue, kept up to date by what is published. Joins, replays and moderators are served from the
mirror. When a thousand clients rejoin a server, Redis is read once and not a thousand times. The
cost is memory: a room takes the space of its replay buffer on every server where it has members.

### Nothing published is lost for good

Redis pub/sub sends a message once and forgets it. If a server's connection drops for a moment,
what was published then is gone. So every change to a room carries a `rev`, which counts events and
queue changes together. A server that gets `rev` 9 after 7 reads what it lacks from Redis and
applies it before anything newer. It also compares after each reconnect, and every 10 seconds, which
covers the last message before a silence.

Clients see none of this, apart from a short delay. If a server was away for longer than the replay
buffer reaches, its members get `replay_unavailable` and resync.

Redis Streams would keep the messages, but reading them needs a blocking connection that lists all
rooms again after each event. Pub/sub with a counter gets to the same result, and with 1,000 rooms
per server it does not send 1,000 room names along with every read.

### How long a room lives

The keys have a time to live. Every server with members in the room renews it every 10 seconds. It is
`roomGraceMs` plus 20 seconds, so a room stays for at least `roomGraceMs` after the last member has
left, or after the last server has crashed, and two failed renewals in a row do no harm. No server
has to know about the others.

### When Redis is away

- Members stay connected. No events arrive, because none can be put in order.
- An emit or a moderator's decision is answered with `unavailable`. `broadcast` rejects, and
  `onAdapterError` is called. Nothing is queued: a vote should not count minutes after it was sent.
- "Unavailable" means "may not have happened". If the connection breaks after Redis ran the script,
  the event is out and the sender is still told this.
- A client that wants to join is disconnected with code 1013 and tries again after a random wait.
- A command without an answer fails after 5 seconds, and a connection that is silent for 15 seconds is
  replaced.

### When Redis loses data

- **It comes back empty.** The first server that looks creates the room again with a new epoch.
  Members on every server get a fresh `joined` and `replay_unavailable`, and resync without
  reconnecting.
- **It comes back with an old copy**, from a snapshot or a replica that lagged behind. This is worse,
  because the epoch is the same and the next events would get a `seq` that clients have already seen
  and would drop as duplicates. A server that has seen a later `rev` than Redis has notices this, and
  the room starts over under a new epoch.
- **Not covered:** the same, if every server that saw the later events is gone too, for example when
  all machines lose power at once. A client that rejoins with a `seq` ahead of the room is told to
  resync, but one that rejoins after the room has caught up is not. Without snapshots
  (`save ""`) Redis comes back empty instead, and this cannot happen. Rooms are short-lived, so
  there is little to gain from snapshots.

### Moving between servers

A client may reconnect to any server, and no sticky sessions are needed. If it was on a server that
was slightly ahead, it asks to continue from a `seq` that the new server has not heard of yet. That
server then reads from Redis before it answers.

### Moderation

Taking an event out of the queue and giving it a `seq` is one script. Of two moderators on two
servers only one can win, and no event can leave the queue without going out. Every server hears of
new and decided events in the same order.

### In a package of its own

`@live-wire/redis` depends on [`@redis/client`](https://github.com/redis/node-redis), the official
one. A server that runs alone does not install it. `ioredis` would have worked as well, but its own
README points new projects to `node-redis`.

## Consequences

- Every event makes a round trip to Redis before anyone sees it, its sender included. On one machine
  this added about 1 ms or less. Between machines it is the network's round trip.
- Redis has to hold every room's replay buffer. With events of 330 bytes that is about 0.3 MiB for a
  full buffer of 1,000. Redis must not evict keys: use `maxmemory-policy noeviction`.
- One Redis is one point of failure. When it stops, no room gets events until it is back. A replica
  with automatic failover shortens that. The adapter connects to one address, so the failover has to
  happen behind it, as managed Redis services do.
- A connection's emits wait for each other, so one client can send one event per round trip.
- All servers need the same `replayBufferSize`, `roomGraceMs` and `maxPendingPerRoom`. Otherwise
  each script call applies the options of the server that made it.
- `roomSize()` and `metrics()` count one server's connections. Add them up in your monitoring.
- `ts` comes from the server that accepted the event. If clocks differ, it can go backwards within a
  room. Order never depends on it.
- Whoever can write to this Redis can send events to every client. What servers read from it is
  checked for its shape, but the payload is not matched to its schema a second time.

## Not done

- **Redis Cluster.** A room's keys share a hash tag, so they would stay together. The client and
  sharded pub/sub are not wired up.
- **Several Redis servers without a cluster**, with rooms divided between them. This would be the
  next step at more than about 70,000 events per second.
- **Sending an event to the members on the same server before Redis has answered.** It would save the
  round trip and give up the single order.
