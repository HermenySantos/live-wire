# @live-wire/loadtest

Load tests for a live-wire server: many rooms going live at once, slow clients and mass
rejoins. The results are in [docs/load-test.md](../../docs/load-test.md).

```sh
pnpm loadtest go-live --rooms 100 --clients 50 --per-second 5
```

It only tests servers and a Redis or NATS that it starts itself, on 127.0.0.1. There is no option for a URL.
`redis-server` has to be installed for `--servers` above 1, `--adapter redis` and `sequencing`, and
`nats-server` for `--adapter nats` (streams on disk) and `nats-memory`.

## Tests

| name           | what happens                                                      | options (defaults)                                                                                                                                                                            |
| -------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `go-live`      | all rooms fill up in one second, then get events at a steady rate | `rooms` (100), `clients` per room (50), `per-second` (1), `bytes` (200), `seconds` (10), `backlog`, `servers` (1), `adapter` (`memory`, `redis`, `nats` or `nats-memory`), `client-processes` |
| `slow-clients` | some clients of one room stop reading                             | `healthy` (100), `stalled` (100), `per-second` (200), `bytes` (1000), `seconds` (30), `mark-kib`                                                                                              |
| `burst`        | many events are sent at once to clients that read normally        | `clients` (100), `sizes` in MiB (0.5,1,2,4,6,8), `bytes` (1000), `mark-kib`                                                                                                                   |
| `rejoin`       | rooms lose their network at the same moment and come back         | `outages` in seconds (1,5,15,25,35), `sizes` in clients per room (1,10,50), `rooms` for each combination (20), `per-second` (1), `bytes` (200), `grace-seconds`, `buffer-size`                |
| `buffers`      | every room fills its replay buffer                                | `rooms` (500), `events` (1000), `bytes` (200)                                                                                                                                                 |
| `sequencing`   | servers broadcast through a broker as fast as it hands out seqs   | `servers` (3), `adapter` (`redis`), `rooms` (1), `in-flight` per server (50), `bytes` (200), `seconds` (5)                                                                                    |

`per-second` is for each room, and `bytes` is padding on top of an envelope of about 130 bytes.
Options without a default leave the server's own default in place.

## How it measures

- The server has a process to itself, so its memory and CPU are its own. The simulated clients
  share the remaining cores. They are real live-wire clients that validate every frame.
- Latency runs from when an event was **due** until a client's handler got it. A server that
  falls behind sends late. Counting from the moment it did send would hide that delay. Timers
  in Node add up to about 1 ms.
- Percentiles are exact and taken over the samples of all clients together.
- Look at `busiest client process` first. Near 100%, the clients were the bottleneck, and the
  result says nothing about the server.
- Run one test at a time and close everything else.
