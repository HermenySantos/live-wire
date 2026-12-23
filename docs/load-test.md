# Load test

Baseline for week 8 of the [roadmap](../ROADMAP.md), measured on 22 December 2026 with
[`packages/loadtest`](../packages/loadtest). Everything up to the last section covers one server
process. [Several processes with Redis](#several-processes-with-redis) is from week 9.
What to make of it is in [Scaling live-wire](./scaling.md), and how Redis and NATS compare is in
[Memory, Redis or NATS](./choosing-an-adapter.md).

## Setup, and what it cannot show

A cloud VM with 4 cores (Intel Xeon, 2.8 GHz), 15 GiB of memory, Linux 6.18 and Node 22.24. The
server had one core and three client processes shared the rest. Each result is from one run of a
few seconds unless it says otherwise. Events are 327 bytes on the wire, except where noted.

Server and clients shared one machine and talked over loopback, so:

- **There was no network.** Latencies are the server's part only. There was no TLS either, which
  adds work to every connection.
- **Nobody was on a phone.** Clients were cut off or stalled on command, and both ends noticed a
  cut at once. How often real phones drop, and for how long, has to come from real events.
- **Loopback may make sending look too expensive**, because the kernel does some of the
  receiver's work inside the sender's call.

The clients were never the bottleneck: the busiest client process stayed below 40% while the
server was fanning out, and at 73% or below while clients were joining.

## Going live

Everyone connects within one second. Each room has 50 clients and gets 1 event per second.
The server listened with a backlog of 4,096 (see below).

| clients         | in the room, p50 | p95           | p99           | fan-out p50 | p95    | p99    | memory per connection |
| --------------- | ---------------- | ------------- | ------------- | ----------- | ------ | ------ | --------------------- |
| 1,000           | 3 ms             | 22 ms         | 33 ms         | 0.9 ms      | 2.7 ms | 4.2 ms | 11.7 KiB              |
| 5,000 (13 runs) | 118 to 568 ms    | 163 to 644 ms | 184 to 696 ms | 0.8 ms      | 2.4 ms | 3.7 ms | 11.7 KiB              |
| 10,000          | 1,410 ms         | 1,702 ms      | 1,761 ms      | 0.9 ms      | 3.0 ms | 5.2 ms | 11.6 KiB              |

- All clients got in, and no event was lost.
- **One process lets in roughly 4,000 clients per second**, without an `onJoin` hook. Beyond that,
  people queue, which is why 10,000 clients wait over a second. The join times at 5,000 clients
  vary so much between runs because that is just past the limit.
- Memory is the server process's RSS. The kernel's socket buffers come on top.

### The accept queue

Node asks the kernel to hold at most 511 connections that it has not accepted yet. When 5,000
clients arrive in a second, the queue overflows and the kernel drops the rest. Those clients try
again after a full second. Three runs each:

| backlog       | in the room, p50 | p95               |
| ------------- | ---------------- | ----------------- |
| 511 (default) | 173 to 244 ms    | 1,046 to 1,075 ms |
| 4,096         | 371 to 487 ms    | 474 to 570 ms     |

To raise it, create the HTTP server yourself, call `http.listen({ port, backlog: 4096 })` and pass
it as `server`. The kernel caps the value at `net.core.somaxconn`.

## How much one process can send

5,000 clients in 100 rooms, with more and more events per second.

| deliveries per second, asked | done             | fan-out p50   | p99            |
| ---------------------------- | ---------------- | ------------- | -------------- |
| 5,000                        | 5,000            | 0.8 ms        | 3.7 ms         |
| 25,000 (2 runs)              | 25,000           | 0.8 to 1.1 ms | 6.5 to 14.6 ms |
| 35,000                       | 34,600           | 80 ms         | 126 ms         |
| 50,000 to 100,000 (6 runs)   | 31,600 to 40,300 | seconds       | seconds        |

- **The ceiling is about 32,000 to 40,000 deliveries per second. Plan for 25,000.** Above the
  ceiling, the delay grows for as long as the load lasts.
- A delivery is one event to one client. 25,000 a second is 5,000 clients at 5 events per second,
  or 25,000 clients at 1.
- In a CPU profile, about three quarters of the server's working time went to the system call that
  writes to a socket, once per client and event. JSON and validation were too small to matter,
  because a broadcast is encoded once per room. A binary format would hardly raise this ceiling.
  Sending several events in one write might.
- This covers events from `server.broadcast`. What clients emit is also parsed and validated, and
  that was not measured.

## The three defaults

### `highWaterMarkBytes`, 1 MiB: keep it

100 of 200 clients in a room stopped reading, with events of 1.1 KB at 200 per second:

|                                          | normal kernel buffers | small kernel buffers |
| ---------------------------------------- | --------------------- | -------------------- |
| behind when disconnected                 | 4.8 MiB               | 1.3 MiB              |
| most waiting in Node for one client      | 1.0 MiB               | 1.0 MiB              |
| healthy clients disconnected             | 0                     | 0                    |
| healthy clients, p50 before, then during | 4.4, then 1.2 ms      | 2.3, then 1.3 ms     |
| healthy clients, p99 before, then during | 28, then 25 ms        | 9, then 38 ms        |

- It does its job. Memory in Node stops at the mark, and the rest of the room is not cut off or
  noticeably slowed. The p99 moved both ways between runs, so do not read much into it.
- **The kernel holds up to 3.8 MiB more, and Node cannot see it.** With 100 stalled clients the
  kernel used 390 MiB for TCP, both ends included. "Small" caps the send buffer
  (`net.ipv4.tcp_wmem`) at 128 KiB, which is closer to a slow phone, where the kernel does not
  grow its buffer as far.
- 1 MiB waiting costs less than 1 MiB of memory for events of 1.1 KB, because a room's clients
  share the text of each event. For events of 138 bytes it costs about 2 MiB.
- **Bursts:** with normal kernel buffers, 8 MiB sent at once disconnected nobody. With small ones,
  three healthy clients survived 2 MiB and not 4 MiB. 1 MiB is over 3,000 events of 327 bytes.
- **The mark does not find dead connections in quiet rooms.** At 1 event per second, 1 MiB is 53
  minutes of events. That needs heartbeats, not a lower mark. (They were added after this test, see
  [ADR 0001](./design/0001-architecture.md#heartbeats).)

_Not settled:_ whether a real phone on a bad network, but alive, would be cut off too early. That
depends on its bandwidth, which loopback does not have.

### `replayBufferSize`, 1,000 events: keep it, without a time bound

A client that lost its network was back up to 10 seconds after the network was, because that is the
longest wait between two attempts. So the buffer has to cover the outage plus 10 seconds:

| events per second in the room | what 1,000 events cover | longest outage that is always replayed |
| ----------------------------- | ----------------------- | -------------------------------------- |
| 1                             | 17 minutes              | 16 minutes, if the room stays alive    |
| 10                            | 100 s                   | 90 s                                   |
| 50                            | 20 s                    | 10 s                                   |
| 100                           | 10 s                    | none                                   |

- The test agrees. At 50 events per second, every client was replayed after a 5 second outage.
  After 15 seconds only 75% were, and the rest had to resync.
- **A 60 second bound would not help.** Above 17 events per second the count is reached first. Below
  that, a time bound only throws away events that a client could still have used.
- It would not make rejoining cheaper either. When 500 clients came back after 15 seconds and missed
  up to 970 events each, the slowest had caught up in 19 ms.
- What it would save is memory. A full buffer takes 0.35 MiB (1.1 MiB with events of 1.1 KB), so
  1,000 such rooms take 350 MiB, three times as much as 10,000 connections. A smaller
  `replayBufferSize` saves the same without a clock.
- **Busy rooms need a larger value:** events per second, times the longest outage in seconds plus 10.

_Not settled:_ how long real clients stay away. `onRejoin` now reports `missedForMs`, the age of the
oldest event a client missed. Log it at a real event. If hardly anyone rejoins with a gap over a
minute, a time bound costs nothing and can be reconsidered.

### `roomGraceMs`, 30 seconds: keep it

Every client of a room lost its network at once. 20 rooms of each size:

| outage | rooms of 1: lost | rooms of 10 | rooms of 50 |
| ------ | ---------------- | ----------- | ----------- |
| 1 s    | 0                | 0           | 0           |
| 5 s    | 0                | 0           | 0           |
| 15 s   | 0                | 0           | 0           |
| 20 s   | 0                | 0           | 0           |
| 25 s   | 7                | 0           | 0           |
| 28 s   | 13               | 1           | 0           |
| 35 s   | 20               | 20          | 20          |

- **An outage of up to 20 seconds is always safe:** the 30 seconds minus the 10 that a client may
  wait. A larger room survives longer, because one early client is enough to keep it.
- A lost room is not a silent loss. All 1,220 clients in the 35 second outage were told to resync.
- Longer is cheap: an empty room costs at most its replay buffer. In a busy room it is of no use
  beyond the time the buffer covers.

_Not settled:_ how common it is that everyone leaves at once for more than 20 seconds. The test also
makes this look worse than it is. When a phone loses its signal, the server does not notice at
first, and the room counts as occupied until it does.

## Several processes with Redis

Measured later on the same day, on a VM of the same size that turned out to be faster. **Compare
these numbers with each other and not with the ones above.** Three server processes, Redis 7.0 and
three client processes shared the 4 cores. 5,000 clients in 100 rooms, every room spread over all
servers, 6 seconds per run:

| servers       | deliveries per second, asked | done             | fan-out p50   | p99         |
| ------------- | ---------------------------- | ---------------- | ------------- | ----------- |
| 1, no Redis   | 25,000                       | 25,000           | 0.6 ms        | 13 ms       |
| 1, with Redis | 25,000                       | 25,000           | 0.8 ms        | 6 ms        |
| 3, with Redis | 25,000                       | 25,000           | 1.5 ms        | 6 ms        |
| 1, no Redis   | 45,000                       | 45,000           | 0.6 ms        | 7 ms        |
| 1, with Redis | 45,000                       | 45,000           | 3.5 ms        | 63 ms       |
| 3, with Redis | 45,000                       | 45,000           | 1.5 ms        | 12 ms       |
| 1, no Redis   | 70,000 (2 runs)              | 49,000 to 50,000 | over a second | over 2 s    |
| 3, with Redis | 70,000 (2 runs)              | 70,000           | 1.9 to 2.5 ms | 28 to 59 ms |
| 3, with Redis | 90,000                       | 90,000           | 15 ms         | 96 ms       |

- **Three processes sent 90,000 per second where one stops at 50,000.** No event was lost.
- **The limit of three was not found.** At 90,000 the busiest client process was at 86% and all 4
  cores were in use, so the machine was the limit. More servers need more machines to measure.
- Going through Redis adds about 1 ms or less on one machine. Between machines, add the network's
  round trip.
- p99 moves a lot between runs of 6 seconds, so do not read much into differences of 10 ms.

### How many events Redis can put in order

Three servers broadcast as fast as they could, to rooms without members:

| rooms | waiting per server | events per second | wait for a seq, p50 | p99    | Redis CPU per event |
| ----- | ------------------ | ----------------- | ------------------- | ------ | ------------------- |
| 1     | 50                 | 79,000            | 1.8 ms              | 5.2 ms | 12 us               |
| 100   | 50                 | 72,000            | 2.0 ms              | 5.3 ms | 13 us               |
| 1     | 1                  | 33,000            | 0.1 ms              | 0.2 ms | 29 us               |

- **One Redis core puts about 70,000 events per second in order**, for all rooms together. It does not
  matter how they are spread over rooms.
- An event costs Redis less than one delivery costs a server (about 20 us), and most events are
  delivered to many clients. In the runs above Redis never used more than 9% of a core. This is why
  [ADR 0002](./design/0002-redis.md) lets Redis do the counting.

_Not measured:_ servers and Redis on separate machines, which is how this would really run, and a
Redis that is also busy with something else.

## Run it again

```sh
pnpm loadtest go-live --rooms 200 --backlog 4096 --seconds 8     # and --rooms 20, 100
pnpm loadtest go-live --per-second 10 --backlog 4096 --seconds 6 # and 5, 7, 12, 15, 20
pnpm loadtest slow-clients --seconds 25
pnpm loadtest burst --clients 3
pnpm loadtest rejoin                                             # and --outages 20,28
pnpm loadtest rejoin --per-second 50 --sizes 20 --rooms 4 --outages 5,15
pnpm loadtest rejoin --per-second 40 --sizes 50 --rooms 10 --outages 15
pnpm loadtest buffers                                            # and --bytes 1000

# With redis-server installed. --per-second 5, 9, 14, 18, and --adapter redis for one server
pnpm loadtest go-live --servers 3 --client-processes 3 --backlog 4096 --seconds 6 --per-second 14
pnpm loadtest sequencing                                         # and --rooms 100, --in-flight 1
```

The runs with small kernel buffers were made after `sysctl -w net.ipv4.tcp_wmem="4096 16384 131072"`
as root. It changes the whole machine, so set it back afterwards.
