# Roadmap

A 12-week plan, about 20 hours a week, starting November 2026. Each week ends with something
that runs, has tests and is written up. Dates are targets, not promises.

| Week | Theme                        | Milestone (definition of done)                                                                                                                                                                                                      |
| ---- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | Foundations                  | Monorepo, strict TypeScript, CI. `defineEvents`, envelope and codec with tests. Minimal server and client with an integration test. ADR 0001 drafted. **(done in the first commit)**                                                |
| 2    | Protocol hardening           | Protocol version negotiation on connect. Typed error frames end to end. Property-based tests for the codec. Limits: frame size, rooms per connection, room id rules documented.                                                     |
| 3    | Reconnect                    | Reconnecting transport in the client: jittered exponential backoff, re-join on open, connection state events (`connecting`, `open`, `reconnecting`, `closed`). Fault-injection tests that kill sockets mid-stream.                  |
| 4    | Replay                       | Bounded per-room ring buffer on the server. `join` accepts `sinceSeq`. Server replays or answers `replay_unavailable` so the client can resync. Client gap detection. Rooms keep their seq through a grace period after they empty. |
| 5    | Per-room ordering under load | Ordering guarantees written down and tested with concurrent emitters. Server-side hooks (`onJoin`, `onEmit`) with typed context and authorization.                                                                                  |
| 6    | Back-pressure                | High-water marks on `bufferedAmount`. Per-event policy: `drop`, `latest-wins` (coalesce) or `must-deliver` (disconnect slow consumer). Metrics for queue depth and drops.                                                           |
| 7    | Moderation queue             | Approve-before-broadcast: events marked `moderated` go to a queue, a moderator client approves or rejects, approved events are sequenced at approval time. Audit log.                                                               |
| 8    | Load-test harness            | `packages/loadtest`: simulate N rooms going live at the same second with M clients each. Report connect time, p50, p95 and p99 fan-out latency, memory per connection. Baseline numbers for one Node process published in docs.     |
| 9    | Redis pub/sub                | Adapter interface for cross-process fan-out. Redis implementation. Sequence assignment strategy across processes (per-room owner or Redis `INCR`) chosen in an ADR. Load test across 3 processes.                                   |
| 10   | Broker                       | NATS (or Kafka) adapter. Replay backed by the broker's retention instead of memory. Comparison write-up: memory vs Redis vs broker.                                                                                                 |
| 11   | Developer experience         | Build and publish ESM packages to npm. Typed React hook (`useLiveEvent`). Docs site or polished README per package. Second example (live Q&A with moderation).                                                                      |
| 12   | Write-up and 0.1             | Scaling design doc finalized (one Node server, then Redis, then a broker), with real numbers from the harness. 0.1.0 release, changelog, blog post.                                                                                 |

## Out of scope for 0.1

- Binary encodings (MessagePack, Protobuf). The codec is pluggable so this can come later.
- End-to-end encryption, presence and CRDT document sync.
- Hosted service. live-wire is a library.
