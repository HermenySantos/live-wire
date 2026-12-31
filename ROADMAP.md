# Roadmap

A 12-week plan, about 20 hours a week, from Monday 14 December 2026 to Sunday 7 March 2027.
Each week ends with something that runs, has tests and is written up. Dates are targets, not
promises.

**Everything below except the blog post was done by 24 December 2026**, when 0.1.0 was released, well ahead
of these dates. What came
after that is in the [changelog](./CHANGELOG.md), and what does not scale yet is in
[Scaling live-wire](./docs/scaling.md#what-does-not-scale-yet).

## Done before the restart (31 October 2026)

Foundations: monorepo, strict TypeScript, CI. `defineEvents`, envelope and codec with tests.
Minimal server and client with an integration test. ADR 0001 drafted.

## Plan

| Week | Dates                     | Theme                        | Milestone (definition of done)                                                                                                                                                                                                      |
| ---- | ------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | 14 to 20 Dec 2026         | Replay                       | Bounded per-room ring buffer on the server. `join` accepts `sinceSeq`. Server replays or answers `replay_unavailable` so the client can resync. Client gap detection. Rooms keep their seq through a grace period after they empty. |
| 2    | 21 to 27 Dec 2026         | Buffer (holidays)            | No new theme. Catch up on Week 1 if needed, otherwise rest.                                                                                                                                                                         |
| 3    | 28 Dec 2026 to 3 Jan 2027 | Reconnect                    | Reconnecting transport in the client: jittered exponential backoff, re-join on open, connection state events (`connecting`, `open`, `reconnecting`, `closed`). Fault-injection tests that kill sockets mid-stream.                  |
| 4    | 4 to 10 Jan 2027          | Back-pressure                | High-water marks on `bufferedAmount`. Per-event policy: `drop`, `latest-wins` (coalesce) or `must-deliver` (disconnect slow consumer). Metrics for queue depth and drops.                                                           |
| 5    | 11 to 17 Jan 2027         | Protocol hardening           | Protocol version negotiation on connect. Typed error frames end to end. Property-based tests for the codec. Limits: frame size, rooms per connection, room id rules documented.                                                     |
| 6    | 18 to 24 Jan 2027         | Per-room ordering under load | Ordering guarantees written down and tested with concurrent emitters. Server-side hooks (`onJoin`, `onEmit`) with typed context and authorization.                                                                                  |
| 7    | 25 to 31 Jan 2027         | Moderation queue             | Approve-before-broadcast: events marked `moderated` go to a queue, a moderator client approves or rejects, approved events are sequenced at approval time. Audit log.                                                               |
| 8    | 1 to 7 Feb 2027           | Load-test harness            | `packages/loadtest`: simulate N rooms going live at the same second with M clients each. Report connect time, p50, p95 and p99 fan-out latency, memory per connection. Baseline numbers for one Node process published in docs.     |
| 9    | 8 to 14 Feb 2027          | Redis pub/sub                | Adapter interface for cross-process fan-out. Redis implementation. Sequence assignment strategy across processes (per-room owner or Redis `INCR`) chosen in an ADR. Load test across 3 processes.                                   |
| 10   | 15 to 21 Feb 2027         | Broker                       | NATS (or Kafka) adapter. Replay backed by the broker's retention instead of memory. Comparison write-up: memory vs Redis vs broker.                                                                                                 |
| 11   | 22 to 28 Feb 2027         | Developer experience         | Build and publish ESM packages to npm. Typed React hook (`useLiveEvent`). Docs site or polished README per package. Second example (live Q&A with moderation).                                                                      |
| 12   | 1 to 7 Mar 2027           | Write-up and 0.1             | Scaling design doc finalized (one Node server, then Redis, then a broker), with real numbers from the harness. 0.1.0 release, changelog, blog post.                                                                                 |

## Out of scope for 0.1

- Binary encodings (MessagePack, Protobuf). The codec is pluggable so this can come later.
- End-to-end encryption, presence and CRDT document sync.
- Hosted service. live-wire is a library.
