# Memory, Redis or NATS

All three give a room one order of events, replay after a drop and a moderation queue, and application
code is the same with each. They differ in what they survive and what they cost.

**Start with memory. Go to Redis when one process is not enough. Choose NATS if a room has to survive
a crash of the broker, or if you run NATS already.**

|                                            | memory                  | [Redis](../packages/redis)     | [NATS JetStream](../packages/nats)       |
| ------------------------------------------ | ----------------------- | ------------------------------ | ---------------------------------------- |
| server processes                           | 1                       | many                           | many                                     |
| something else to run                      | no                      | Redis                          | NATS 2.11 or later                       |
| who numbers the events                     | the process             | a script of ours in Redis      | the stream                               |
| where replay comes from                    | a buffer in the process | a list that the script trims   | the stream's own retention               |
| a live-wire server crashes                 | rooms are lost          | nothing is lost                | nothing is lost                          |
| the broker crashes and restarts            |                         | rooms are lost, clients resync | rooms go on                              |
| the broker's machine is gone               |                         | no events until it is replaced | with 3 replicas, no events for 5 to 10 s |
| events put in order per second (3 servers) |                         | 73,000 to 76,000               | 20,000 to 21,000                         |
| an empty room in the broker                |                         | under 1 KiB                    | 50 to 85 KiB                             |
| a full replay buffer in the broker         |                         | 0.4 MiB                        | about 1 MiB of memory, plus disk         |
| limit of the moderation queue              | exact                   | exact                          | may be exceeded for a moment             |

"Rooms are lost" means that clients are told to resync and the room starts again under a new epoch. It
is never silent. Redis can also be set up with replicas or persistence, which
[ADR 0002](./design/0002-redis.md) discusses and which was not tested.

## Numbers

Measured on 22 December 2026, on one VM, one run after another. Three server processes, the broker and the
clients shared 4 cores, so compare the columns with each other and not with
[other runs](./load-test.md). Each number is from one run of 5 seconds. The NATS here keeps its
streams on disk.

### Delivering events

100 rooms with 50 clients each. Each room is spread evenly over the servers.

|                                         | 1 server, memory | 3 servers, Redis | 3 servers, NATS |
| --------------------------------------- | ---------------- | ---------------- | --------------- |
| **asked for 25,000 deliveries/s:** done | 25,000           | 25,000           | 25,000          |
| p50                                     | 0.9 ms           | 2.0 ms           | 2.5 ms          |
| p99                                     | 15 ms            | 19 ms            | 35 ms           |
| broker CPU                              |                  | 6% of a core     | 14% of a core   |
| **asked for 70,000 deliveries/s:** done | 45,400           | 70,000           | 69,800          |
| p50                                     | over a second    | 8 ms             | 10 ms           |
| p99                                     | over 2 seconds   | 173 ms           | 120 ms          |
| broker CPU                              |                  | 9% of a core     | 25% of a core   |

No event was lost in any of them. For events that go to many clients, the choice of broker hardly
matters: the time goes into writing to sockets. At 70,000 all cores were busy, so do not read much into
which p99 is higher.

### Putting events in order

Three servers broadcast as fast as they could, to rooms without members:

|                                            | Redis       | NATS, on disk | NATS, in memory |
| ------------------------------------------ | ----------- | ------------- | --------------- |
| events per second, 1 room                  | 76,000      | 20,000        | 19,000          |
| events per second, 100 rooms               | 73,000      | 21,000        | 20,000          |
| wait for a seq, p50, 50 waiting per server | 1.8 ms      | 6.9 ms        | 7.8 ms          |
| wait for a seq, p50, 1 waiting             | 0.1 ms      | 0.5 ms        | 0.5 ms          |
| broker CPU per event                       | 11 to 12 us | 64 to 70 us   | 73 to 76 us     |
| server CPU per event                       | 15 us       | 93 us         | 96 us           |

- An event costs more with NATS on both sides: NATS publishes it a second time after storing it, and
  the client library parses headers that Redis does not have.
- Keeping streams in memory was not faster. NATS does not wait for the disk with every message.
- With NATS all 4 cores were close to busy. On separate machines it may do better.

### Opening many rooms

1,000 rooms with 3 clients each, all within one second, on 3 servers:

|                      | 1 server, memory | Redis  | NATS, on disk | NATS, in memory |
| -------------------- | ---------------- | ------ | ------------- | --------------- |
| in the room, p50     | 122 ms           | 103 ms | 767 ms        | 1,118 ms        |
| in the room, p99     | 210 ms           | 165 ms | 1,089 ms      | 1,490 ms        |
| broker memory, after |                  | 20 MiB | 247 MiB       | 141 MiB         |

This is where NATS is weakest, because every room is a stream. In this test the servers of a room
often opened it at the same time. Then each created a stream, and all but one were deleted again.

## Not measured

- Brokers and servers on separate machines, which is how this would really run.
- The speed of a NATS cluster with 3 replicas. Every event then waits for a second node.
- More than 1,000 rooms.
- Kafka. [ADR 0003](./design/0003-nats.md) explains why there is no adapter for it.

## Run it again

```sh
pnpm loadtest go-live --client-processes 3 --backlog 4096 --seconds 5 --per-second 5 # and 14
pnpm loadtest go-live --client-processes 3 --backlog 4096 --seconds 5 --per-second 5 --servers 3
pnpm loadtest go-live --client-processes 3 --backlog 4096 --seconds 5 --per-second 5 --servers 3 --adapter nats
pnpm loadtest go-live --client-processes 1 --backlog 4096 --seconds 5 --rooms 1000 --clients 3 --servers 3 --adapter nats
pnpm loadtest sequencing --adapter nats # and --rooms 100, --in-flight 1, --adapter nats-memory
```

The memory of a full replay buffer was measured with 500 rooms of 1,000 events with 200 bytes of padding.
