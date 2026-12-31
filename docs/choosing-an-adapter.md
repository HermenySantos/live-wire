# Memory, Redis or NATS

All three give a room one order of events, replay after a drop and a moderation queue, and application
code is the same with each. They differ in what they survive and what they cost.

**Start with memory. Go to Redis when one process is not enough. Choose NATS if a room has to survive
a crash of the broker, or if you run NATS already.**

|                                                                       | memory                  | [Redis](../packages/redis)     | [NATS JetStream](../packages/nats)       |
| --------------------------------------------------------------------- | ----------------------- | ------------------------------ | ---------------------------------------- |
| server processes                                                      | 1                       | many                           | many                                     |
| something else to run                                                 | no                      | Redis                          | NATS 2.11 or later                       |
| who numbers the events                                                | the process             | a script of ours in Redis      | the stream                               |
| where replay comes from                                               | a buffer in the process | a list that the script trims   | the stream's own retention               |
| a live-wire server crashes                                            | rooms are lost          | nothing is lost                | nothing is lost                          |
| the broker crashes and restarts                                       |                         | rooms are lost, clients resync | rooms go on                              |
| the broker's machine is gone                                          |                         | no events until it is replaced | with 3 replicas, no events for 5 to 10 s |
| events put in order per second, [our setup](#putting-events-in-order) |                         | 89,000 to 103,000              | 53,000 to 61,000                         |
| an empty room in the broker                                           |                         | under 1 KiB                    | 50 to 85 KiB                             |
| a full replay buffer in the broker                                    |                         | 0.4 MiB                        | about 1 MiB of memory, plus disk         |
| limit of the moderation queue                                         | exact                   | exact                          | may be exceeded for a moment             |

"Rooms are lost" means that clients are told to resync and the room starts again under a new epoch. It
is never silent. Redis can also be set up with replicas or persistence, which
[ADR 0002](./design/0002-redis.md) discusses and which was not tested.

## Numbers

Everything ran on one VM with 4 cores: three server processes, the broker and, where there are any, the
clients. So compare the columns with each other and not with [other runs](./load-test.md). NATS is a single
server with 1 replica, and keeps its streams on disk unless a column says otherwise.

"Delivering events" and "Opening many rooms" were measured on 22 December 2026, with one run of 5 seconds for
each number. "Putting events in order" is from 31 December 2026, on another VM.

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

How fast can servers get a `seq` for an event? This is about our adapters on one small machine. **It is
not a benchmark of NATS**, which was not at its limit here.

The setup, for both brokers:

|                |                                                                                                                                      |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| machine        | one cloud VM with 4 cores (Intel Xeon, 2.1 GHz) and 15 GiB of memory, Linux 6.18. Broker and servers share it and talk over loopback |
| servers        | 3 Node processes (Node 22.24), each with one connection to NATS, or two to Redis                                                     |
| load           | each server keeps 50 broadcasts waiting for their `seq`, so 150 in total. It sends the next one when an answer arrives               |
| event          | 200 bytes of padding, about 270 bytes as stored                                                                                      |
| listeners      | none. The rooms have no members, so nothing is sent to clients and no server subscribes to the room                                  |
| NATS           | one `nats-server` 2.15.4, started with `-js` and otherwise its defaults. Client: `@nats-io/jetstream` 3.4                            |
| what a room is | one stream, 1 replica, file or memory storage, `max_msgs` 1,000, `republish` on                                                      |
| one event      | one JetStream publish that waits for its ack, because the number in the ack is the `seq`. No batches                                 |
| Redis          | one Redis 7.0.15 without persistence. One event is one call of a script that counts, stores, trims and publishes                     |

Measured on 31 December 2026, 3 runs of 5 seconds each, after a second of warm-up:

|                                            | Redis             | NATS, on disk    | NATS, in memory  |
| ------------------------------------------ | ----------------- | ---------------- | ---------------- |
| events per second, 1 room                  | 98,000 to 103,000 | 54,000 to 61,000 | 55,000 to 62,000 |
| events per second, 100 rooms               | 89,000 to 96,000  | 53,000 to 60,000 | 57,000 to 62,000 |
| wait for a seq, p50, 50 waiting per server | 1.4 to 1.6 ms     | 2.2 to 2.5 ms    | 2.1 to 2.5 ms    |
| wait for a seq, p50, 1 waiting per server  | 0.1 ms            | 0.2 ms           | 0.2 ms           |
| broker CPU per event, 1 room               | 9 to 10 us        | 13 to 15 us      | 15 to 17 us      |
| server CPU per event, 1 room               | 11 to 12 us       | 35 to 38 us      | 34 to 37 us      |

- **With NATS, our Node servers were the limit.** With 500 waiting per server instead of 50, they put
  78,000 events per second in order (one run). The busiest server was then at 98% of its thread, and NATS
  used 84% of one core, though it can use several. With Redis the same test did 113,000, and there Redis
  itself was at 100% of the one core it runs scripts on.
- Keeping streams in memory was not faster. By default NATS does not wait for the disk with every
  message.
- Separate machines, more servers or batches of events would give other numbers. None of that was tried.

#### Why this page used to say 20,000

Until 31 December 2026 this table said 20,000 to 21,000 events per second for NATS and 73,000 to 76,000 for
Redis. **The NATS number was low because of our adapter.** When a server sent an event to a room that it
had no members in, the adapter first looked up the room with a JetStream API request, for every single
event. All events of this test are of that kind. Now it [remembers the room](./design/0003-nats.md#epochs-and-lifetime). The fix
is on `main` and will be in 0.2.0. Version 0.1.0 on npm does not have it.

On the VM of the table above, the old adapter did 25,000 and 26,000 (two runs). The rest of the difference
is the VM, which is faster than the one used before. The other tables on this page are from the earlier VM. Their
rooms had members on every server, where the adapter never did the lookup.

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
pnpm loadtest sequencing --adapter nats # and --adapter nats-memory, --adapter redis
# each also with --rooms 100, --in-flight 1, --in-flight 500
```

The memory of a full replay buffer was measured with 500 rooms of 1,000 events with 200 bytes of padding.
