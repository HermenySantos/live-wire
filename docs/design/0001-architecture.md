# ADR 0001: Architecture of live-wire

- **Status:** Accepted for v0. Scaling to several processes is in [ADR 0002](./0002-redis.md)
  (Redis) and [ADR 0003](./0003-nats.md) (NATS)
- **Date:** 2026-11
- **Author:** Hermenegildo Santos

## Context

Real-time features for live events have a sharp load profile. Traffic is near zero, then many
rooms go live in the same minute, each with hundreds or thousands of clients on unreliable
networks. Mistakes are visible to everyone at once and cannot be retried later. Most WebSocket
code in the wild hand-writes message types on both sides, has no ordering or replay story,
and treats slow clients the same as fast ones.

## Goals

1. **One schema, two ends.** Every event is defined once with Zod. Server and client types are
   inferred from it, and every incoming frame is validated at the boundary.
2. **Per-room ordering.** All members of a room see events in the same order.
3. **Recoverable disconnects.** A client that drops for a few seconds can rejoin and receive
   what it missed, or learn reliably that it must resync.
4. **Protect the fast from the slow.** One slow consumer must not increase latency for the
   rest of the room or grow server memory without bound.
5. **Moderation as a primitive.** Approve-before-broadcast is part of the protocol.
6. **A clear scaling path** from one Node process to many, without changing application code.

## Non-goals

- Global total ordering across rooms.
- Exactly-once delivery. Delivery is at-least-once with client-side de-duplication by `seq`.
- Persistence beyond a bounded replay window. live-wire is not a database or an event store.
- Binary encodings, encryption and presence in v0.

## Decision

### Message envelope

Every frame is a versioned JSON object, validated with Zod on receipt.

Client to server:

| kind       | fields                                                  |
| ---------- | ------------------------------------------------------- |
| `join`     | `v`, `roomId`, `sinceSeq?`, `epoch?`                    |
| `leave`    | `v`, `roomId`                                           |
| `emit`     | `v`, `roomId`, `type`, `data`, `emitId?`                |
| `moderate` | `v`, `roomId`, `id`, `decision` (`approve` or `reject`) |
| `ping`     | `v`                                                     |

Server to client:

| kind       | fields                                                                             |
| ---------- | ---------------------------------------------------------------------------------- |
| `event`    | `v`, `roomId`, `seq`, `ts`, `type`, `data`                                         |
| `joined`   | `v`, `roomId`, `seq` (last seq issued in the room), `epoch?`, `moderator?`         |
| `left`     | `v`, `roomId`                                                                      |
| `skipped`  | `v`, `roomId`, `fromSeq`, `toSeq` (both included)                                  |
| `pending`  | `v`, `roomId`, `id`, `ts`, `type`, `data`, to moderators only                      |
| `resolved` | `v`, `roomId`, `id`, to moderators only                                            |
| `decided`  | `v`, `roomId`, `emitId`, `decision` (`approved` or `rejected`), to the sender only |
| `pong`     | `v`, the answer to `ping`                                                          |
| `error`    | `v`, `code`, `message`, `roomId?`, `emitId?`                                       |

- `v` is the protocol version. A breaking change bumps it. See "Version negotiation".
- `roomId` is 1 to 128 characters from `[A-Za-z0-9_.:-]`. See "Limits".
- `seq` is a per-room integer with a single writer: the server process, or Redis or NATS when several
  processes share a room. It starts at 1 and increases by exactly 1 per event.
- `epoch` names one run of a room's `seq` counter. It is a random string that the server picks
  when it creates the room, so a `seq` means something only together with its epoch. Clients
  store it and compare it, and never read anything into it. The server always sends it. It is
  optional in the schema because it was added without bumping `v`: an older peer ignores it.
- `emitId` names one emit, so that its sender knows what an answer is about. The client picks it, and
  the server only repeats it to that client. It is optional because it was added without bumping `v`. An
  older server ignores it, and an older client sends none and so never gets a `decided` it cannot read.
- `ts` is server time in epoch milliseconds at sequencing. It is informational and never used
  for ordering.
- Payloads (`data`) are validated against the event's schema on the server, and again on the
  client, so a compromised or buggy peer cannot inject malformed data into application code.
- A payload may nest at most 64 arrays and objects. Parsing deeper JSON works, but encoding
  it again overflows the stack, so a small frame of brackets could stop the server.

### Errors

Every refusal reaches the application as a typed code, never as a string to parse. `message`
is for logs, and is kept short however bad the input was.

| code                  | cause                                                          | connection |
| --------------------- | -------------------------------------------------------------- | ---------- |
| `invalid_json`        | the frame is not JSON                                          | stays open |
| `unsupported_version` | `v` is not a version the server speaks                         | stays open |
| `invalid_envelope`    | a field is missing or invalid, or binary                       | stays open |
| `unknown_event`       | an emit with a type the server does not have                   | stays open |
| `invalid_payload`     | `data` fails the event's schema or depth                       | stays open |
| `not_in_room`         | an emit to a room that was not joined                          | stays open |
| `too_many_rooms`      | a join over the limit per connection                           | stays open |
| `join_forbidden`      | `onJoin` refused, or the member was removed, see Authorization | stays open |
| `emit_forbidden`      | `onEmit` refused, see Authorization                            | stays open |
| `rate_limited`        | an emit over the limit per second                              | stays open |
| `queue_full`          | a moderated emit, and the queue is full                        | stays open |
| `moderate_forbidden`  | a decision from someone who is no moderator                    | stays open |
| `not_pending`         | a decision on an event not in the queue                        | stays open |
| `replay_unavailable`  | see Ordering and replay                                        | stays open |
| `unavailable`         | the adapter's shared state is out of reach                     | stays open |

- `roomId` is set when the envelope was valid, so an application can tell which room an error
  is about. `emitId` is set when the error answers an emit that had one.
- `unavailable` answers an emit or a decision. It says "this may not have happened", because the
  connection can break after the change was made. A join that fails in the same way gets no error
  frame. The server closes the connection with the standard code 1013 (try again later), and the
  client reconnects after a random wait, as after any drop. An error frame would need a second
  retry timer in the client, and would tell older clients nothing.
- The client adds two codes of its own. `decode_failed` is a frame it could not read, with the
  decoder's code in `reason`. `frame_too_large` stands for close code 1009. The server cannot
  send an error frame there, because the rest of the connection is unreadable.
- The client checks room ids, join options and payloads before sending, and fails the call
  itself. A malformed join would otherwise wait for an answer that cannot name its room.

### Authorization

- The application decides who may do what, in two server callbacks. `onJoin` is asked about
  every join and `onEmit` about every valid emit from a member. Both get the HTTP request that
  opened the connection, which carries the cookies, headers and URL. Both may be async.
- A callback instead of signed room tokens that the server verifies. A callback can use
  whatever sessions the application already has, can look at the payload, and can change its
  answer at any time. An application that wants tokens can verify them inside the callback,
  while the reverse is not possible. The cost is a lookup per join, at the moment when a room
  goes live, where a token needs only a signature check. The application can cache per
  connection, because the request object stays the same. The load test found a limit of about
  4,000 joins per second even without a hook, so a slow lookup is not the only thing to watch.
- `onJoin` also names the moderators, see Moderation.
- Only the answer `true` allows, or `"moderator"` from `onJoin`. A hook that throws, rejects or answers anything else refuses,
  so a broken check lets nobody in. The error goes to `onHookError` on the server, and the
  client is not told about it.
- A temporary failure in a hook is therefore a refusal too, and the client does not retry it.
  A hook that depends on a service that can blink should retry inside the hook.
- `onJoin` also runs on the rejoins that a client sends after a drop or a gap, so access that
  was taken away ends at the next rejoin. A member that is refused leaves the room.
- `server.removeMembers` ends access between joins. The application picks the members by the request
  that opened their connection, which is how it knows them everywhere else.
  - It answers `join_forbidden`, as a refused rejoin does. A new code would say more, but a 0.1 client
    could not read it and would believe that it is still in the room. This one makes every client
    drop the room and stay away.
  - It does not keep anyone out: `onJoin` does. So the application changes what `onJoin` answers first.
    A join that is being decided at that moment is ended too, because its hook may have looked before
    the change. An emit whose hook is still running is refused.
  - What the member sent before stays in the room and in the moderation queue.
  - It works on one server, because the choice is a function over requests, and neither can travel.
    `server.removePerson` takes a name instead and reaches every server. See
    [ADR 0004](./0004-people-across-servers.md).
- The two refusals have separate codes, because a refused join ends the client's membership
  and a refused emit does not. The client drops a room it is refused, and does not ask for it
  again when it reconnects.
- Without hooks everything is allowed, so any member can send any event type, including ones
  the application meant for the server only. `server.broadcast` is trusted and skips `onEmit`.

### Limits

| limit                      | value                                       | over the limit              |
| -------------------------- | ------------------------------------------- | --------------------------- |
| incoming frame             | 64 KiB (`maxPayloadBytes`)                  | connection closed with 1009 |
| rooms per connection       | 32 (`maxRoomsPerConnection`)                | `too_many_rooms`            |
| emits per connection       | 20 per second (`maxEmitsPerSecond`)         | `rate_limited`              |
| emits of one event         | none, set with `maxEmitsPerMinute`          | `rate_limited`              |
| joins per connection       | 10 per second (`maxJoinsPerSecond`)         | the connection waits        |
| invalid frames             | 10 per second (`maxInvalidFramesPerSecond`) | the connection waits        |
| bytes waiting for a client | 1 MiB (`highWaterMarkBytes`)                | see Back-pressure           |
| events waiting per room    | 1,000 (`maxPendingPerRoom`)                 | `queue_full`                |
| room id                    | 1 to 128 of `[A-Za-z0-9_.:-]`               | `invalid_envelope`          |
| event name                 | 1 to 64 characters                          | `defineEvents` throws       |
| payload nesting            | 64 arrays and objects                       | `invalid_payload`           |

- The first eight are server options. The rest are part of the protocol, because both ends
  check them and must agree.
- The frame limit counts UTF-8 bytes of the whole frame, envelope included. It is enforced by
  `ws` before the frame is held in memory. 64 KiB is far above a chat message or a vote, and
  small enough that a crowd of clients cannot fill memory with half-sent frames.
- The room limit counts rooms the connection is in now. Joining one of them again is free.
- The emit limit is a token bucket that holds one second's worth, so a client that was quiet may
  send 20 events at once and then 20 per second. An emit over it is refused and gets no `seq`.
  - Refused and not delayed. Reading more slowly would lose nothing, but an application that
    sends too fast would fall further and further behind without being told. An error shows up
    the first time.
  - The connection stays open. Closing it would make the client reconnect, rejoin and replay,
    which costs more than the refusals.
  - It is checked before `onEmit`, so a flood never reaches the application's own lookups. An emit
    that `onEmit` or the queue then refuses has used up its place, and so has one to a room the
    connection is not in.
  - It protects rooms, hooks and moderators. The server still reads and validates every frame.
  - It is per connection, and one person can open many. `limitBy` names the person behind a request,
    and all connections of one person then share the limits on emits. live-wire cannot know who that
    is by itself: an address can stand for a whole office, and a user id is the application's.
  - What a person has used is remembered until all of their buckets are full again, so reconnecting does
    not help. Forgetting them then changes nothing.
  - `limitBy` is not async. It runs for every emit, and before `onEmit`, to keep a flood away from
    lookups. `onJoin` has run by then and can have stored the user. If `limitBy` fails, the emit counts
    for its connection alone: without an answer there is still a limit.
  - Servers that share rooms tell each other ten times per second what each person used. Asking about
    every emit would cost a round trip each. See [ADR 0004](./0004-people-across-servers.md).
- `maxEmitsPerMinute` sets a stricter limit per event type, with a bucket that holds one minute's
  worth. It is per minute because the events that need it, such as questions to a moderator, come
  a few at a time. An emit has to pass both limits. It has no default, because only the
  application knows what is much.
- Joins and invalid frames reach no other client, but a join costs an `onJoin` lookup and up to a
  whole replay, and an invalid frame costs a decode and an answer. Both have a token bucket too.
  - Over the limit the server waits, and reads nothing more from that connection until it goes on. An
    emit is refused instead, because a late vote may be worse than none. A late join is still what
    the client wants. A refusal would need a retry timer in the client, and a 0.1 client would wait
    for its `join` forever, because it does not take `rate_limited` for an answer to one.
  - The join bucket holds at least `maxRoomsPerConnection`, so a client that reconnects gets all of
    its rooms back without waiting.
  - Once the connection has closed, a join or an invalid frame over the limit is dropped. If it still
    waited, a flooder would stay a member of its rooms for as long as its last frames take. If it ran
    at once, connecting, flooding and hanging up in a loop would skip the limit.
  - `leave`, `ping` and `moderate` are not limited. They are cheap and call no hook.
  - `server.metrics()` counts the waits as `throttled`, because no client is told about them.
- Frames from the server have no size limit of their own. The application controls what it
  broadcasts, and the high-water mark bounds what can wait for one client.
- Room ids are case-sensitive. No characters need escaping in a Redis key or a URL path. `.`
  separates tokens in a NATS subject, so a broker adapter has to account for it.

### Version negotiation

- The version is agreed in the WebSocket handshake, through the standard subprotocol list. The
  client offers `live-wire.v<N>` for every version it speaks, then plain `live-wire`. The
  server answers with its newest version that the client also offered. This costs no round
  trip, and when a room goes live a `hello` exchange would cost every client one.
- If they share no version, the server answers `live-wire`, which means "no version in
  common", and closes with code 4010. Refusing the handshake would be simpler, but a browser
  hides the reason, and the client would retry without end. These two names and the code can
  never change, because they are what peers of different versions still understand.
- A client that gets this answer reports `unsupported_version` to the application and closes
  for good. In a browser the fix is a page reload that loads a newer client.
- A new version is therefore deployed to servers first, with the old one still supported. A
  newer client that reaches an old server in the middle of a deploy would stay closed.
- A client that offers no subprotocol is taken to speak version 1, which keeps command line
  tools usable. Every frame still carries `v`, and a wrong one gets an `unsupported_version`
  error instead of a complaint about the envelope.
- Adding an optional field, a frame kind, an error code or an event type does not bump `v`.
  Peers ignore a field they do not know, and report a frame they do not know and carry on.
  Removing or changing the meaning of anything does bump it.

### Ordering guarantees

1. **One order per room.** Every member sees a room's events in `seq` order. A member may miss
   events (see Back-pressure and `replay_unavailable`), but never sees two in a different order
   from anyone else.
2. **A connection's own order is kept.** Its frames are handled one at a time, in the order
   they arrived, even when a hook is async. Two emits keep their order, an emit sent right
   after a `join` is checked after that join, and frames sent before a disconnect still count.
3. **Between connections, acceptance decides.** An emit gets its `seq` when `onEmit` has allowed
   it, not when it was sent or received. An emit with a quick check can overtake one with a slow
   check. `server.broadcast` is accepted at once and can overtake too.
4. **A refused emit leaves no trace.** It gets no `seq`, so there is no hole to replay.

Not guaranteed: any order between rooms, any order between an old connection and the one that
replaces it, or that `ts` never goes backwards (it follows the server's clock).

- Handling one frame at a time means a slow hook for one room also delays the same connection's
  other rooms. Per-room queues would avoid that, but a join counts against a limit over all
  rooms, and "in the order you sent them" is easier to rely on. Other connections never wait.
- While a hook is pending, the server stops reading from that connection. A client that keeps
  sending fills its own buffers, and the server holds only the frames it had already read.
- A hook that never settles blocks its own connection for good, so hooks need their own
  timeouts. The live-wire client gives up on such a connection after 30 seconds and tries again.

### Ordering and replay

- Each room has a single writer of `seq`. In a single process this is the in-memory
  `MemoryAdapter`, and with several it is a script in Redis or a stream in NATS. Ordering is therefore the order in
  which that writer accepts emits.
- Each room keeps a bounded ring buffer of its last N encoded frames (default 1,000). Frames
  are stored already encoded so replay costs no re-serialization. The bound is a count and not
  a time. A limit of 60 seconds was planned too, and the [load test](../load-test.md) spoke
  against it: in a busy room the count is reached first, and in a quiet one the limit would only
  throw away events that a returning client could still use. A client is back up to 10 seconds
  after its network, so N should be at least the events per second in the room, times the
  longest outage to cover in seconds plus 10.
- On reconnect the client sends `join` with `sinceSeq`, the highest seq it has seen (0 if
  none). The join always succeeds: the server sends `joined` with the room's current seq
  first. If `sinceSeq` equals that seq, there is nothing to replay. If the buffer still holds
  `sinceSeq + 1`, the server replays from there in order, then streams live events. Otherwise
  (the frames have left the buffer, or `sinceSeq` is ahead of the room, for example after a
  restart) it sends a `replay_unavailable` error and then live events, with no partial
  replay. The client resyncs through an application-defined snapshot at least as fresh as
  `joined.seq`.
- A room's `seq` restarts at 1 when the server restarts or the room's grace period ends, and
  the new count can pass a returning client's `lastSeq`. So `join` also carries the `epoch`
  that `sinceSeq` was seen under. If it is not the room's current epoch, the server answers
  `replay_unavailable` even when `sinceSeq` fits the buffer. It does not replay the new epoch
  from 1, because the end of the old one may have been missed too and is gone. The cost is
  one resync per room for every client after a restart, including clients that had missed
  nothing. A `join` with `sinceSeq` and no `epoch` is checked by range only.
- `event` and `skipped` do not carry the epoch, because it cannot change between two `joined`
  frames on one connection. If a room is lost while it has members, which can happen when it is
  shared between servers, the server sends each of them a new `joined` followed by
  `replay_unavailable`, as if they had rejoined. Clients need no code for this.
- Clients drop any event with `seq <= lastSeq` (duplicates after replay) and treat
  `seq > lastSeq + 1` as a gap that triggers replay: the client holds the event back and
  sends one `join` with `sinceSeq = lastSeq` on the same connection. The replay brings the
  missing events and the held-back ones again, in order.
- `skipped` tells one connection that the server left out a range of events on purpose (see
  Back-pressure). The client moves `lastSeq` to `toSeq`. Without it, every dropped event
  would look like a gap and be replayed to the client that was too slow for it. The range
  has a start so that a real loss just before it is still noticed as a gap.
- An event the client cannot decode, because its type is unknown or its payload is invalid,
  still has a valid envelope. The client reports the error and moves `lastSeq` past it.
  Otherwise the event would look like a gap, and its replay would fail in the same way without
  end. This is what lets a server add an event type while older clients are connected.
- A client never surfaces `replay_unavailable` as a failure. It tells the application to
  resync, moves its `lastSeq` to the `joined` seq and keeps delivering live events.
- The server reports every `join` with `sinceSeq` (events missed, age of the oldest one,
  outcome, whether the epoch changed, oldest buffered seq) through an optional hook, so the replay window can be sized
  from real rejoin gaps.
- Rooms keep their counter and buffer for a grace period after the last member leaves, so a
  room that empties during a network blip does not restart at 1. With an adapter the room lasts a little
  longer than that, never shorter. The default of 30 seconds covers every outage of up to 20 seconds, because a client may wait 10 seconds before its next attempt.

### Reconnect

- The client replaces a dropped socket until the application calls `close()`, whatever the
  close code, including when the very first attempt fails. There is no attempt limit. The one
  exception is a server with no protocol version in common, where a retry cannot help.
- The wait before attempt `n` is random between 0 and `min(10 s, 1 s * 2^(n - 1))` (full
  jitter), so an audience that dropped together does not come back together. The 10 second
  cap is well under the server's 30 second room grace period, so rooms survive short outages.
- The backoff resets only after a connection has stayed open for the maximum delay. A server
  that accepts connections and then drops them is not hit at the shortest delay forever.
- On open, the client first sends `join` for every room the application has joined and not
  left, with `sinceSeq = lastSeq` and the room's `epoch`. Only then does it report `open`, so
  emits follow the joins.
- Joins made while offline wait for the connection. Emits throw: a queue would need a bound
  and an expiry, and only the application knows whether a late event still makes sense. An
  emit sent just before a drop may or may not have arrived, because emits are not
  acknowledged.
- The client reacts to the socket's `close` event, and to silence. See Heartbeats.

### Heartbeats

A connection can die without either end being told, for example when a phone loses its signal or
a router forgets it. TCP may need many minutes to notice, or never does if nothing is sent. So
each end looks for itself, because neither can tell the other.

- **The server** sends every connection a WebSocket ping every 30 seconds (`heartbeatMs`), and
  drops one from which nothing arrived since the ping before. That is 30 to 60 seconds after its
  last sign of life. Browsers answer these pings themselves, also in a background tab where timers
  are slowed down. A ping with its answer took about 0.02 ms
  of server CPU time in a quick test, so 10,000 connections cost under 1% of a core.
- **The client** sends a `ping` frame after 15 seconds of silence (`heartbeatMs` too), and gives up
  after another 15. It then reconnects as after any drop, so a viewer looks at a frozen page for
  30 seconds at most, plus the wait before the retry. It does not wait for the old socket's `close`
  event, which on a dead connection can take long to come.
- The client needs a frame of its own because a browser neither lets a page send WebSocket pings nor
  shows it the server's. It asks only when it has heard nothing, so a busy room costs no extra
  frames.
- Anything that arrives counts as a sign of life, on both ends.
- While `onJoin` or `onEmit` runs, the server does not read from that connection. It does not count
  that silence against the client. The client cannot know the reason, though, and reconnects if a
  hook takes longer than its two waits, so a hook that always takes over 30 seconds never lets
  anybody in.
- A server that was stuck or suspended first reads what has arrived in the meantime, and only then
  drops anyone. Otherwise one long pause would disconnect the whole audience.
- A ping waits its turn behind data already on its way. A client that needs longer than a heartbeat
  to read that data is dropped although it is alive. It reconnects and continues from the last
  event it got.
- A dead connection stays in its rooms until it is dropped, which also keeps an otherwise empty room
  alive. The room's grace period starts after that.
- `server.metrics()` counts these drops as `deadDisconnects`.

### Back-pressure

- Each event type declares a delivery policy next to its schema. It applies only to
  connections that are slow; everyone else gets every event.
  - `must-deliver` (default): the slow connection is closed with code 4008. The client
    reconnects and replays what it missed.
  - `latest-wins`: only the newest pending event of that type is kept per room and
    connection, and sent when the connection has drained. It suits scoreboards, poll results
    and cursors.
  - `drop`: the event is skipped for that connection, for ephemeral reactions.
- A connection is slow when its `bufferedAmount` reaches the high-water mark (default 1 MiB).
  It stops being slow at half the mark, so it does not flap around one number. The send
  callback reports progress, so there is no polling timer. A `must-deliver` event is refused
  only at the high-water mark itself.
- Skipped events still get a `seq` and still enter the replay buffer, because other members
  receive them. Before the next event the server sends `skipped` for the missing range.
  Pending events go out in `seq` order, so per-room ordering holds.
- A replay is read from the room's buffer as the socket drains, and fills it only to half the
  high-water mark. Writing a whole replay at once could pass the mark, and the next live event
  would then disconnect a healthy client that had just reconnected, again and again. Live
  events for a room that is still replaying wait in the room's buffer. If the buffer evicts
  the next frame a replay needs, the connection is closed with 4008, and the rejoin gets
  `replay_unavailable`.
- Replies (`joined`, `left`, `error`) count as `must-deliver`, so a client that sends requests
  and never reads cannot grow server memory.
- Memory per connection is therefore bounded by the high-water mark, plus one frame, plus one
  pending event per `latest-wins` type and room.
- The close is graceful: the client still receives what was buffered, so every reconnect makes
  progress. A connection that has not drained within 30 seconds is destroyed. Until it is gone
  it counts as a member of its rooms, which also keeps an otherwise empty room alive.
- A single burst larger than the high-water mark can make healthy clients look slow, because Node
  sends it faster than a network takes it. The mark has to be above the largest burst.
- `bufferedAmount` leaves out what the kernel has already taken, which was up to 3.8 MiB per
  connection in the [load test](../load-test.md). A client is therefore further behind than the
  mark when it is disconnected, and the server's memory use is higher than Node reports.
- The mark does not find a dead connection in a quiet room, because filling 1 MiB can take an
  hour there. Heartbeats do.
- `server.metrics()` reports queue depth and the totals of dropped events, coalesced events
  and slow disconnects.

### Moderation

Events whose type is marked `moderated` are not sequenced on emit. They enter a per-room queue
visible to moderator connections only. Approval sequences and fans them out like any other event,
so ordering reflects the approval order, which is what audiences actually see.

- A moderator gets the queue as `pending` frames: all of it right after `joined`, then each new
  event as it comes in. `pending` has no `seq`, because the event has no place in the room yet.
- A moderator answers with `moderate`. Once an event is approved or rejected, every moderator
  gets `resolved` for it, so all of them see the same queue.
- `id` is random and not a counter. A counter starts again when the server restarts, and a
  click meant for the old event 5 could then approve a new event 5 that nobody has read.
- `onJoin` names the moderators by answering `"moderator"` instead of `true`. The role is per
  room and is decided again on every join. The client does not ask for the role. If it did, an
  application whose `onJoin` overlooked that field would make anyone a moderator. The cost is
  that a moderator cannot join as an ordinary member, unless the application tells the two
  apart itself, for example by the URL.
- A server with a `moderated` event and no `onJoin` does not start, because nobody could ever
  approve anything.
- `onEmit` runs before the queue, so moderators only see events that are allowed. Everyone's
  emits wait, a moderator's too. `server.broadcast` is trusted and skips the queue.
- The first decision wins. The event leaves the queue as it is decided, so a second moderator
  gets `not_pending`, and an event cannot be approved twice.
- The sender is told the decision with `decided`, which names the emit by its `emitId`. It says nothing
  about who decided, or why. It is not told that the event waits: an application knows that from
  `events.moderated(type)`.
  - An approval is told too, right after the event itself. The sender sees its event arrive either way,
    but could not know which of two equal ones it was.
  - The server that holds the sender's connection sends it, wherever the decision was made. It
    remembers `emitId` only for that connection and only while it is in the room.
  - So it is best effort. A sender that reconnected while its event waited does not hear of it. Keeping
    the answer for them would need a name for the person that outlives a connection, and somewhere to
    keep it. With Redis there is also no answer if this server had lost its connection at that moment,
    because Redis keeps no record of decisions. An application where each answer counts can store them in
    `onModeration`.
- The queue holds at most 1,000 events per room. When it is full, new events are refused with
  `queue_full` and nothing older is thrown away: the sender can be told, and a moderator never
  loses an event while reading it. The cost is that a flood can fill the queue and lock others
  out. The emit limit slows that down but does not stop it: at 20 per second, one connection
  fills 1,000 places in 50 seconds. An application that takes questions from strangers should
  allow each of them only a few, with `maxEmitsPerMinute` and `limitBy`.
- All moderators share one queue on the server, and each connection keeps only its position in
  it. `pending` frames are sent as the socket drains, up to half the high-water mark, as in a
  replay. Otherwise a long queue would disconnect exactly the person who has to shorten it.
- The audit log is a callback. `onModeration` gets every submission, approval and rejection,
  with the requests of the sender and the moderator, and the application writes it where it
  wants. Keeping a log in live-wire would make it a database, which is a non-goal. Nothing
  waits for the callback, so a slow or failing log cannot hold up a live event. The cost is
  that a decision can take effect without its record; the failure goes to `onHookError`.
- With several servers, `submittedBy` is undefined in the record of a decision if the sender is
  connected to another server, because an HTTP request cannot travel. The `submitted` record has it,
  under the same `id`.
- The queue lives with its room, in memory, in Redis or in NATS. It survives the sender leaving, but not the
  loss of that memory, nor the end of the grace period of a room that everyone has left. In the audit log
  that is a submission without a decision.

### Scaling path

When to move from one stage to the next, and how many servers to run, is in
[Scaling live-wire](../scaling.md).

1. **One Node process.** Rooms, sequencing and replay buffers are in memory. In the
   [load test](../load-test.md) one process let in about 4,000 clients per second, held 10,000 at
   12 KiB each and made 32,000 to 40,000 deliveries (one event to one client) per second.
2. **Several Node processes with Redis pub/sub.** Clients connect to any node behind a load
   balancer. A script in Redis gives each event its `seq`, stores it and publishes it to the nodes
   that have members in the room. [ADR 0002](./0002-redis.md) has the design and its limits.
3. **A broker (NATS JetStream).** Each room is a stream, and an event's number in it is its `seq`.
   What can be replayed is what the stream retains, on disk and on several machines if wanted. Nodes
   still keep a copy in memory to serve joins from. [ADR 0003](./0003-nats.md) has the design.

The server talks to an `Adapter` interface (open, append, submit, decide), so application code is
identical at every stage. Assigning a `seq`, storing the event and publishing it are one method and
not three, because an adapter that did them one after the other could not promise an order.
`broadcast` returns a promise at every stage for the same reason, although one process does not
need it.

## Consequences

- JSON is easy to debug and good enough for v0. A broadcast is encoded once per room, and in the
  load test the time went to writing to sockets, not to encoding. The codec is isolated so a
  binary format can be added.
- Validating on both ends costs CPU per frame. This is deliberate. The cost of validating what
  clients emit is not measured yet, and trusted server-to-server paths may skip re-validation.
- Single-writer sequencing caps throughput per room at what one writer can sequence. Live
  events have many rooms rather than one giant room, so this is the right trade.

## Open questions

- Should the client expose an async iterator API alongside `on`?
- Should the server be able to remove a member between joins, for example a banned user?
- What is the right default replay window for mobile clients on flaky networks? This needs
  `missedForMs` from `onRejoin` at real events. A load test cannot answer it.
