import { type CommandParser, defineScript } from "@redis/client";

// Redis runs one script at a time and nothing in between, which is what makes it the single
// writer of every room's `seq`. No script reads a payload: Redis' own JSON library turns `[]`
// into `{}` and rounds large numbers, so payloads pass through as text.
//
// Every script but the last gets a room's three keys, in this order:
//   KEYS[1]  hash: `epoch`, `seq` and `rev`. The room exists as long as this key does.
//   KEYS[2]  list: the last events, oldest first. The last one is the one at `seq`.
//   KEYS[3]  hash: the moderation queue, from event id to "<rev> <event>".
//
// `rev` counts every change to a room: events, and what enters and leaves the queue. Changes are
// published as "<epoch> <rev> <kind> <seq or id> <event or decision>", so that a process that missed one can
// tell from the next.

/** A key that a script has just created gets the time to live that the room has left. */
const EXPIRE_WITH_ROOM = `
local function expireWithRoom(key)
  redis.call('PEXPIRE', key, redis.call('PTTL', KEYS[1]))
end`;

const PUBLISH = `
local function publish(epoch, kind, name, body)
  local rev = redis.call('HINCRBY', KEYS[1], 'rev', 1)
  redis.call('PUBLISH', ARGV[1], epoch .. ' ' .. rev .. ' ' .. kind .. ' ' .. name .. ' ' .. body)
end`;

const APPEND_EVENT = `
local function appendEvent(epoch, body, keep)
  local seq = redis.call('HINCRBY', KEYS[1], 'seq', 1)
  if redis.call('RPUSH', KEYS[2], body) == 1 then expireWithRoom(KEYS[2]) end
  redis.call('LTRIM', KEYS[2], -keep, -1)
  publish(epoch, 'event', seq, body)
  return seq
end`;

/** ARGV: channel, event, events to keep. Returns the seq, or 0 if there is no such room. */
const APPEND = `${EXPIRE_WITH_ROOM}${PUBLISH}${APPEND_EVENT}
local epoch = redis.call('HGET', KEYS[1], 'epoch')
if not epoch then return 0 end
return appendEvent(epoch, ARGV[2], tonumber(ARGV[3]))`;

/** ARGV: channel, id, event, limit. Returns 1, 0 if the queue is full, -1 if there is no room. */
const SUBMIT = `${EXPIRE_WITH_ROOM}${PUBLISH}
local epoch = redis.call('HGET', KEYS[1], 'epoch')
if not epoch then return -1 end
local waiting = redis.call('HLEN', KEYS[3])
if waiting >= tonumber(ARGV[4]) then return 0 end
local rev = redis.call('HGET', KEYS[1], 'rev') + 1
redis.call('HSET', KEYS[3], ARGV[2], rev .. ' ' .. ARGV[3])
if waiting == 0 then expireWithRoom(KEYS[3]) end
publish(epoch, 'pending', ARGV[2], ARGV[3])
return 1`;

/**
 * ARGV: channel, id, event or "" to reject, events to keep. Returns the seq, 0 for a rejection,
 * or -1 if the event is not in the queue. Of two moderators, only one can remove it.
 */
const DECIDE = `${EXPIRE_WITH_ROOM}${PUBLISH}${APPEND_EVENT}
local epoch = redis.call('HGET', KEYS[1], 'epoch')
if not epoch or redis.call('HDEL', KEYS[3], ARGV[2]) == 0 then return -1 end
local seq, decision = 0, 'rejected'
if ARGV[3] ~= '' then
  seq, decision = appendEvent(epoch, ARGV[3], tonumber(ARGV[4])), 'approved'
end
publish(epoch, 'resolved', ARGV[2], decision)
return seq`;

/**
 * Create the room if needed, keep it alive, and return what changed since the caller last looked.
 * ARGV: the epoch, rev and seq the caller has, an epoch for a new room, time to live in ms.
 * Returns epoch, rev, seq, the events the caller lacks, and the whole queue. The last two are
 * empty if the caller has this rev.
 *
 * A caller that has seen a later rev than Redis has proves that Redis went back in time, for
 * example to its last snapshot after a crash. Its next seqs would be ones that clients have
 * already seen, and they would drop those events as duplicates. So the room starts over.
 */
const SYNC = `
local room = redis.call('HMGET', KEYS[1], 'epoch', 'rev', 'seq')
local epoch, rev, seq = room[1], tonumber(room[2]), tonumber(room[3])
local known = epoch == ARGV[1]
if not epoch or (known and rev < tonumber(ARGV[2])) then
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
  epoch, rev, seq, known = ARGV[4], 0, 0, false
  redis.call('HSET', KEYS[1], 'epoch', epoch, 'rev', rev, 'seq', seq)
end
for _, key in ipairs(KEYS) do redis.call('PEXPIRE', key, ARGV[5]) end
if known and rev == tonumber(ARGV[2]) then return {epoch, rev, seq, {}, {}} end
local missing = seq
if known then missing = seq - tonumber(ARGV[3]) end
local events = {}
if missing > 0 then events = redis.call('LRANGE', KEYS[2], -missing, -1) end
return {epoch, rev, seq, events, redis.call('HGETALL', KEYS[3])}`;

/**
 * Write a removal down and wake up the servers, which then read it. KEYS[1] is the log of removals.
 * ARGV: channel, the server that asks, room id, person, how many to keep, time to live in ms.
 */
const REMOVE = `
redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[5], '*',
  'from', ARGV[2], 'roomId', ARGV[3], 'person', ARGV[4])
redis.call('PEXPIRE', KEYS[1], ARGV[6])
redis.call('PUBLISH', ARGV[1], '')
return 1`;

/** The reply is checked with Zod where it is used. */
const script = (source: string, keyCount = 3) =>
  defineScript({
    SCRIPT: source,
    NUMBER_OF_KEYS: keyCount,
    parseCommand(parser: CommandParser, keys: readonly string[], args: readonly string[]) {
      parser.pushKeys([...keys]);
      parser.push(...args);
    },
    transformReply: (reply: unknown) => reply,
  });

export const scripts = {
  append: script(APPEND),
  submit: script(SUBMIT),
  decide: script(DECIDE),
  sync: script(SYNC),
  remove: script(REMOVE, 1),
};
