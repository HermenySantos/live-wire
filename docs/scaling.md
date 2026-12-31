# Scaling live-wire

How far one server goes, what to add when it is not enough, and what that costs. The three stages are
one Node server, several with Redis, and several with a broker (NATS JetStream). Application code is
the same in all three. Only the `adapter` option changes.

This is the summary. The designs are in [ADR 0001](./design/0001-architecture.md),
[ADR 0002](./design/0002-redis.md) (Redis) and [ADR 0003](./design/0003-nats.md) (NATS), more numbers
are in [the load test](./load-test.md), and [Memory, Redis or NATS](./choosing-an-adapter.md) compares
the adapters in detail.

## The short version

| your event                                                    | use                                          |
| ------------------------------------------------------------- | -------------------------------------------- |
| up to 25,000 deliveries per second, and a restart is no drama | one server                                   |
| more than that, or a server may crash without losing rooms    | several servers with Redis                   |
| rooms must also survive a crash of the broker                 | several servers with NATS, up to 1,000 rooms |

A **delivery** is one event sent to one client. It is the number to work out first, because sending is
what a server spends its time on:

> deliveries per second = events per second in a room × clients in that room, added up over all rooms

A keynote with 5,000 viewers and 4 events per second makes 20,000. A quiz with 200 rooms of 50
clients and one event per second makes 10,000. The size of a single room does not matter by itself.

## Measured: one server, two and three

5,000 clients in 100 rooms, every room spread over all servers, 6 seconds per run, on 22 December 2026
with the code of 0.1.0. The table shows the range over 3 runs.

| asked for, per second |           | 1 server, memory | 2 servers, Redis | 3 servers, Redis | 3 servers, NATS  |
| --------------------- | --------- | ---------------- | ---------------- | ---------------- | ---------------- |
| **25,000**            | delivered | 25,000           | 25,000           | 25,000           | 25,000           |
|                       | p50       | 0.8 to 1.0 ms    | 1.4 to 1.5 ms    | 1.7 to 2.3 ms    | 2.3 to 2.6 ms    |
|                       | p99       | 4 to 12 ms       | 7 to 9 ms        | 6 to 9 ms        | 32 to 103 ms     |
| **45,000**            | delivered | 33,000 to 36,000 | 45,000           | 45,000           | 45,000           |
|                       | p50       | about 1 s        | 1.6 to 2.1 ms    | 2.2 to 2.7 ms    | 2.2 to 3.4 ms    |
|                       | p99       | about 2 s        | 18 to 24 ms      | 20 to 40 ms      | 61 to 129 ms     |
| **70,000**            | delivered | 30,000 to 40,000 | 70,000           | 70,000           | 67,000 to 69,000 |
|                       | p50       | over 2 s         | 10 to 47 ms      | 5 to 9 ms        | 68 to 104 ms     |
|                       | p99       | over 4 s         | 151 to 186 ms    | 52 to 103 ms     | 294 to 711 ms    |

- **Past its limit, one server falls further and further behind.** No event was lost, but a vote that
  arrives seconds late is no use. Stay below the limit instead of running at it.
- **Two servers carried 70,000 where one stopped at 30,000 to 40,000**, so the second server added about
  as much as the first.
- **What Redis or NATS adds is 1 to 2 ms** at the median, on one machine. Between machines, add the
  network's round trip.
- Redis used 5 to 10% of a core, NATS 16 to 25%. Neither was the limit.
- At 90,000 per second, two and three servers with Redis came to 79,000 to 90,000. The clients and all 4
  cores were busy by then, so this shows where the machine ends and not where live-wire does. We did
  not find the limit of three servers.

**What these numbers cannot show.** Servers, broker and clients shared one VM with 4 cores (Intel Xeon,
2.8 GHz, Node 22.24) and talked over loopback. There was no real network, no TLS and no phone. Another VM
of the same size reached 50,000 with one server, so measure on yours before a big event:

```sh
pnpm loadtest go-live --client-processes 3 --backlog 4096 --seconds 6 --per-second 5 # and 9, 14, 18
# add --servers 2 --adapter redis, or --servers 3 with redis or nats
```

## Stage 1: one server

Everything is in the memory of one process. There is nothing else to run, and nothing is faster.

| what              | plan for                 | why                                                    |
| ----------------- | ------------------------ | ------------------------------------------------------ |
| deliveries        | 25,000 per second        | writing to a socket, once per client and event         |
| clients arriving  | 4,000 per second         | handshakes and joins. A slow `onJoin` lowers it        |
| connected clients | 10,000 tested            | 9 to 12 KiB each in Node, so 10,000 take about 120 MiB |
| rooms             | 0.35 MiB per full buffer | the last 1,000 events of each room are kept for replay |

More cores do not help a single process, because it sends from one thread. Before adding servers:

- Send less often. Ten poll updates per second look the same as two, and cost five times as much.
- Raise the listen backlog if thousands arrive in the same second. See the
  [server README](../packages/server#many-clients-at-once).

**Move on when** you need more than 25,000 deliveries per second, more than 4,000 arrivals per second, or
when losing the server must not lose the rooms. A restart here makes every client resync.

## Stage 2: several servers with Redis

Clients connect to any server, behind any load balancer that passes WebSockets through. Sticky sessions
are not needed. A script in Redis gives each event its `seq`, stores it and publishes it, in one step.

**How many servers:** deliveries per second divided by 25,000, rounded up, and one more so that the rest
can carry on when one crashes. For 60,000 deliveries that is 3 + 1 = 4.

**What limits it:** one Redis puts about 70,000 _events_ per second in order. With 50 clients per room
that is 3.5 million deliveries, so servers run out long before Redis does.

**What it costs:**

- Redis is a single point of failure. While it is away, members stay connected but no events flow and
  nobody new gets in. If it comes back empty, every client resyncs.
- A room's replay buffer is in Redis and also on every server with members in the room.

**When a server goes away**, by a crash or a deploy, its clients are back within about a second, because the
first retry waits a random time of up to one second. They land on the other servers all at once, and
replay what they missed. So:

- Replace servers one at a time.
- The others have to let that crowd in: with 4,000 arrivals per second and server, 10,000 clients that
  move to three servers take about a second.

This follows from how the client retries and from the single-server numbers. It was not load-tested as a
whole.

**Move on when** rooms have to survive a crash of the broker itself, or if you already run NATS and not
Redis. Not for speed: live-wire is faster with Redis.

## Stage 3: several servers with a broker

Each room is a stream in NATS JetStream, and an event's number in the stream is its `seq`. What can be
replayed is what the stream retains, on disk and, in a cluster, on several machines. A restart of NATS
loses nothing, and nobody has to resync.

**How many servers:** the same as with Redis.

**What it costs**, compared with Redis:

- **Rooms are expensive.** An empty one takes 50 to 85 KiB in NATS instead of under 1 KiB, and 1,000 rooms
  that opened at once took a second. We tested up to 1,000 rooms.
- Fewer events per second in order: 53,000 to 61,000 where Redis did 89,000 to 103,000, with three servers
  and the broker on [one VM](./choosing-an-adapter.md#putting-events-in-order). Our servers were the limit
  there, not NATS.
- A longer p99, as in the table above.

## What does not scale yet

In the order in which we expect it to matter:

1. **More than 70,000 events per second.** That needs several Redis servers with the rooms divided
   between them, or Redis Cluster. Neither is built.
2. **Many thousands of rooms on NATS.** That needs streams that several rooms share. ADR 0003 explains what
   it would take.
3. **Cheaper sending.** Most of a server's time goes into one write per client and event. Putting several
   events into one write might raise the limit of every stage. A binary format would hardly help, because
   encoding happens once per room.

And these are not measured: servers and broker on separate machines, TLS, what clients emit (it is parsed
and validated, so it costs more than a broadcast), and real phones on real networks.
