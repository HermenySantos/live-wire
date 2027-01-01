# ADR 0004: Limits and removals across servers

- **Status:** Accepted
- **Date:** 1 January 2027
- **Builds on:** [ADR 0001](./0001-architecture.md#limits), and the adapters of
  [ADR 0002](./0002-redis.md) and [ADR 0003](./0003-nats.md)

## Context

With Redis or NATS a room can have members on many servers, but two things in 0.2 stopped at the edge of
one server:

- `limitBy` counted what a person emits per server. With connections to three servers they could send three
  times as much, for as long as they liked.
- `removeMembers` takes a function that looks at requests. Neither can be sent to another server, so the
  application had to tell each of them in its own way.

The two have different needs. A count that is a little late does little harm, but it concerns every
emit. A removal is rare, but after a ban it has to arrive.

## Decision

### Limits: count here, tell the others later

Each server decides by itself and at once, from its own count. Ten times per second it tells the others, in
one message, what people with a name have used since the last time. They take it off their own count.

|                        | tell each other later (chosen)    | ask the broker about every emit                    |
| ---------------------- | --------------------------------- | -------------------------------------------------- |
| an emit waits for      | nothing                           | one more round trip, or a check in the same script |
| messages to the broker | at most 10 per second and server¹ | one per emit, also for refused ones                |
| exact                  | on average, not within a moment   | always                                             |
| a flood                | ends at the server                | reaches the broker                                 |
| works the same way on  | anything that can send a message  | Redis. NATS has no scripts                         |

¹ A message holds about 128,000 characters, which is 5,000 people with names of 20 characters. More people
in the same tenth of a second take more messages.

**How much can get through.** Somebody who uses several servers within the same tenth of a second can use the
whole limit on each of them: with `{ question: 3 }` and three servers, 9 questions instead of 3. The
counts then go below zero, and the person is refused everywhere until the time for all 9 has passed. So
the average holds, and only the first burst is larger. For votes that must count once, the application has
to check that itself, as before.

**What may be wrong for a while.** A message is sent once and not stored. If it gets lost, or if a server has
just started, that server knows less than the others and allows more, never more than its own full limit.
Storing the counts would close this gap, and would cost a write for each person and moment.

A server remembers a person until all of their limits are full again. Before, that was a minute after the last
emit, which is too short for someone who is below zero.

Connections without a name keep their own limits and are not shared.

### Removals: a name instead of a function

`server.removePerson(roomId, person)` takes a string, which can travel. The new option `identify` gives the
name of the person behind a request, and each server asks it about its own connections.

- **Not `limitBy`**, though it also names a person. An application may limit by address and ban by user id. If
  one option did both, changing how limits count would quietly break bans.
- **Not `onJoin` again for every member**, which would need no name at all. In a room of 5,000 that is 5,000
  lookups for one ban, and if the database cannot keep up, the refusals empty the room.
- **Not sent as data for a function of the application** on each server. It is more flexible, and everyone
  would have to write the same comparison. `removeMembers` still takes a function, for one server.

`onJoin` is still what keeps a person out, and has to know about the ban first, on every server. `onJoin` often
looks the user up, so `identify` may not know a client yet while its join is being decided. The server
remembers who was removed in the meantime and asks `identify` again after the hook.

### A removal must not get lost

Redis pub/sub and plain NATS messages do not reach a server whose connection is down at that moment. A banned
person would then stay until their next rejoin. So a removal is written down first, and the message only says
that there is something to read:

|       | the log                                                | the message                              |
| ----- | ------------------------------------------------------ | ---------------------------------------- |
| Redis | stream `live-wire:removals`, written in a script       | channel `live-wire:removals`             |
| NATS  | stream `live-wire_removals`, made by the first removal | `live-wire.removed`, through `republish` |

Every server remembers up to where it has read. It reads on after a message, after each reconnect and every 10
seconds. The log keeps the last 10,000 removals or so, for a day. A new server starts at the end of the log,
because nobody was connected to it before.

The caller's own server removes the person at once and without the broker. `removePerson` resolves when the
removal is in the log, and rejects if that failed. Then other servers may not know, and the application
should call it again.

### What an adapter has to do

`Adapter` has a new property `peers`, with `shareUsage` (may get lost) and `remove` (must not). An adapter
that never has several servers sets it to `undefined`. It is required, so that someone with an adapter of their
own gets a type error and not bans that quietly stay on one server.

## Consequences

- **The cost per emit is too small to see.** Two servers with 20 people who emitted 10,000 events as fast as they
  could, in one process on a VM with 4 cores, with Redis or NATS on the same VM. Medians of 6 runs:

  |                                    | Redis   | NATS     |
  | ---------------------------------- | ------- | -------- |
  | emits per second without `limitBy` | 32,700  | 15,300   |
  | emits per second with `limitBy`    | 31,700  | 15,100   |
  | extra messages for 10,000 emits    | 8 to 10 | 14 to 18 |

  Single runs differed by more than 10%, so the gap is within the noise. Without `limitBy` no message is sent.

- 5,000 different people within a tenth of a second take one message of 129 KB. Writing it took 1 ms and applying
  it 4 ms on each other server.
- The names that `limitBy` and `identify` give go through the broker, and those of removed people stay in the log
  for a day. Use ids, not session tokens.
- Servers of 0.2 and 0.3 can share a broker. Those of 0.2 count for themselves and do not hear of removals, so
  bans only work everywhere once all servers run 0.3.
- If a person is removed while a server is cut off, and is allowed in again and rejoins there before it is
  back, that server removes them once more. They have to join again.
- If Redis loses its data before a server has read a removal, that server never hears of it.

## Not done

- **One call for all rooms.** An application calls `removePerson` for each room that the person may be in.
- **Shared limits on joins and invalid frames.** They are per connection, also on one server.
