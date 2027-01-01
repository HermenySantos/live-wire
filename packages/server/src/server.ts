import { randomUUID } from "node:crypto";
import type { Server as HttpServer, IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import {
  CLOSE_TRY_AGAIN_LATER,
  CLOSE_UNSUPPORTED_VERSION,
  type DecodeError,
  decodeClientMessage,
  type EmitMessage,
  type ErrorCode,
  type EventData,
  type EventMap,
  type EventName,
  type EventRegistry,
  type ModerationDecision,
  NO_COMMON_VERSION,
  PROTOCOL_VERSION,
  type RawClientMessage,
  type RawServerMessage,
  SUPPORTED_VERSIONS,
  selectSubprotocol,
} from "@live-wire/core";
import { type RawData, WebSocketServer } from "ws";
import type { AdapterFactory, Removal, Submission } from "./adapter.ts";
import { EmitLimits } from "./emit-limits.ts";
import { Heartbeat } from "./heartbeat.ts";
import {
  ask,
  type EmitAttempt,
  type HookVerdict,
  type JoinAttempt,
  type JoinVerdict,
  type ModerationRecord,
  type ModerationStep,
} from "./hooks.ts";
import { Inbox } from "./inbox.ts";
import { MemoryAdapter } from "./memory-adapter.ts";
import { type DeliveryCounters, Outbox } from "./outbox.ts";
import { type Room, RoomRegistry } from "./rooms.ts";
import { TokenBucket } from "./token-bucket.ts";
import { encodeUsage, parseUsage } from "./usage.ts";

/** What happened on one `join` with `sinceSeq`. Reported through `onRejoin`. */
export interface RejoinReport {
  readonly roomId: string;
  readonly sinceSeq: number;
  /** The room's seq when the join was accepted. */
  readonly roomSeq: number;
  /**
   * True if the client's seq is from before the room was created again (server restart or
   * expired grace period). `missed` then compares two different counters, so ignore it. A
   * larger replay buffer would not have helped.
   */
  readonly epochChanged: boolean;
  /** Events the client missed: `roomSeq - sinceSeq`. Negative when `sinceSeq` is ahead. */
  readonly missed: number;
  /**
   * Age in ms of the oldest event the client missed, which is how far back in time the replay
   * had to reach. Undefined when it missed nothing, and when that event is not in the buffer.
   */
  readonly missedForMs: number | undefined;
  readonly outcome: "replayed" | "unavailable";
  /**
   * Frames in the replay, sent as fast as the client reads them. 0 when the client was
   * caught up or replay was unavailable.
   */
  readonly replayed: number;
  /** Oldest seq still in the room's replay buffer, or undefined when it is empty. */
  readonly oldestSeq: number | undefined;
}

export interface LiveWireServerOptions<E extends EventMap> {
  /** The shared event registry created with `defineEvents`. */
  readonly events: EventRegistry<E>;
  /** Port to listen on. Use 0 for a random free port. Ignored when `server` is set. */
  readonly port?: number;
  readonly host?: string;
  /** Attach to an existing HTTP server instead of opening a port. */
  readonly server?: HttpServer;
  readonly path?: string;
  /**
   * Maximum size of an incoming frame in bytes, envelope included. Defaults to 64 KiB. A
   * larger frame closes the connection with code 1009.
   */
  readonly maxPayloadBytes?: number;
  /**
   * Maximum rooms a single connection may be in at once. Defaults to 32. A join over the
   * limit gets a `too_many_rooms` error, and the connection keeps the rooms it has.
   */
  readonly maxRoomsPerConnection?: number;
  /**
   * Events a single connection may emit per second. Defaults to 20. After a quiet second it may
   * send that many at once. An emit over the limit gets a `rate_limited` error and is not kept,
   * and the connection stays open. It counts every emit, also those that are then refused.
   *
   * It is per connection, and a person can open several: see `limitBy`. For a stricter limit on
   * some events, see `maxEmitsPerMinute`.
   */
  readonly maxEmitsPerSecond?: number;
  /**
   * A stricter limit for some events, on top of `maxEmitsPerSecond`. For example
   * `{ question: 3 }` lets each connection, or each person with `limitBy`, send 3 questions at
   * once and then one every 20 seconds. Over the limit is `rate_limited` too. Set it for
   * moderated events, or one client can fill a room's queue.
   */
  readonly maxEmitsPerMinute?: { readonly [K in EventName<E>]?: number };
  /**
   * Names the person behind a connection, for example by user id or address. All connections with
   * the same name then share the limits on emits, also after a reconnect. Without a name, a
   * connection has its own limits.
   *
   * Servers that share an adapter tell each other about ten times per second what people with a
   * name have emitted. Somebody who uses several servers within that moment can get more through,
   * up to the limit on each server, and is then refused until the average is right again.
   *
   * It is called for every emit and cannot be async. Look the user up in `onJoin`, and keep it in
   * a `WeakMap` under the request.
   */
  readonly limitBy?: (request: IncomingMessage) => string | undefined;
  /**
   * Names the user behind a connection, for `removePerson`. Undefined if there is none. Cannot be
   * async: look the user up in `onJoin` and keep it, as for `limitBy`. It may be the same
   * function, but does not have to be. You may want to limit by address and ban by user id.
   */
  readonly identify?: (request: IncomingMessage) => string | undefined;
  /**
   * Joins a single connection may make per second. Defaults to 10. It may first make as many at
   * once as it may have rooms, so a client that reconnects gets all of its rooms back without
   * waiting. A join over the limit is not refused. It waits, and so does everything the
   * connection sends after it.
   */
  readonly maxJoinsPerSecond?: number;
  /**
   * Frames a single connection may send per second that are not valid: not JSON, an unknown
   * event, or a payload that does not match its schema. Defaults to 10. Over the limit, the
   * connection waits, as for `maxJoinsPerSecond`.
   */
  readonly maxInvalidFramesPerSecond?: number;
  /** Event frames each room keeps for replay on rejoin. Defaults to 1,000. */
  readonly replayBufferSize?: number;
  /**
   * How long an emptied room keeps its seq, replay buffer and moderation queue, in ms. Defaults
   * to 30 seconds. An adapter may keep them a little longer.
   */
  readonly roomGraceMs?: number;
  /**
   * Bytes that may wait for one connection before it counts as slow and each event's
   * delivery policy applies. Defaults to 1 MiB. Keep it above the largest burst you send in
   * one go, or healthy clients will look slow too.
   */
  readonly highWaterMarkBytes?: number;
  /**
   * How often to check that each connection is still there, in ms. Defaults to 30 seconds. One
   * that stays silent from one check to the next is dropped, which is within a minute by
   * default. Clients answer by themselves. A client so slow that it needs longer than this to
   * read what is already on its way is dropped too, and then reconnects and replays.
   */
  readonly heartbeatMs?: number;
  /**
   * Moderated events that may wait for a decision in one room. Defaults to 1,000. An emit
   * over the limit gets a `queue_full` error and is not kept.
   */
  readonly maxPendingPerRoom?: number;
  /**
   * Called on every `join` that carries `sinceSeq`, after the replay starts or the error is
   * sent. Use it to log rejoin gaps and size `replayBufferSize` from real numbers. It runs
   * inside the socket's message handler, so keep it cheap and do not throw.
   */
  readonly onRejoin?: (report: RejoinReport) => void;
  /**
   * Decides whether a client may join a room. Without it, anyone may. A refusal answers
   * `join_forbidden`. It runs on every join, including the rejoins the client sends after a
   * drop or a gap, and refusing a member removes it from the room.
   *
   * Answer `"moderator"` to also let the client see and decide the room's moderation queue.
   * Each join decides the role again. Required if any event is `moderated`, because without
   * it there is nobody to approve them.
   *
   * May be async. The connection's later frames wait for the answer, so give slow lookups a
   * timeout: a hook that never settles blocks its connection.
   */
  readonly onJoin?: (attempt: JoinAttempt) => JoinVerdict;
  /**
   * Decides whether a member may send an event. Without it, any member may send any event
   * type, including ones meant for the server only. A refusal answers `emit_forbidden` and
   * uses no seq. It runs after validation and before the event has a seq, and not for
   * `broadcast`. May be async, as for `onJoin`. A moderated event is checked here first, so
   * moderators only see what is allowed.
   */
  readonly onEmit?: (attempt: EmitAttempt<E>) => HookVerdict;
  /**
   * Called for every moderated event when it enters the queue and when it is approved or
   * rejected. Write it to your own storage to have an audit log: live-wire keeps none. It may
   * be async, but nothing waits for it, so a failed write does not undo a decision. Not called
   * for refused emits, or when a room and its queue expire.
   */
  readonly onModeration?: (record: ModerationRecord<E>) => void | Promise<void>;
  /**
   * Called when `onJoin`, `onEmit` or `onModeration` throws or rejects. After a failed `onJoin`
   * or `onEmit` the attempt is refused, and the client is not told why. Also called when
   * `limitBy` throws, and the emit then counts for its connection only, and when `identify` throws,
   * and `removePerson` then leaves that connection alone. Defaults to `console.error`. Do not throw
   * from it.
   */
  readonly onHookError?: (error: unknown) => void;
  /**
   * Where rooms keep their order, replay buffer and moderation queue. Defaults to this process.
   * To put a room's members on several servers, give all of them an adapter with shared state,
   * such as `redisAdapter` from `@live-wire/redis`, and otherwise the same options.
   */
  readonly adapter?: AdapterFactory;
  /**
   * Called when the adapter cannot reach its shared state. Clients whose emit was lost are told
   * `unavailable`, and clients that could not join are disconnected so that they try again.
   * Defaults to `console.error`. Do not throw from it.
   */
  readonly onAdapterError?: (error: unknown) => void;
  /** Clock used for envelope timestamps. Injectable for tests. */
  readonly now?: () => number;
}

/** A snapshot of queue depth now, and running totals since the server started. */
export interface LiveWireMetrics {
  readonly connections: number;
  /** Connections over the high-water mark that have not drained to half of it yet. */
  readonly slowConnections: number;
  /** Bytes waiting to be written, over all connections. */
  readonly bufferedBytes: number;
  /** Bytes waiting on the connection with the longest queue. */
  readonly maxBufferedBytes: number;
  /** Total `drop` events skipped, counted once per connection that missed one. */
  readonly dropped: number;
  /** Total `latest-wins` events replaced by a newer one before they were sent. */
  readonly coalesced: number;
  /** Total connections closed with `CLOSE_SLOW_CONSUMER`. */
  readonly slowDisconnects: number;
  /** Total connections dropped because nothing was heard from them, see `heartbeatMs`. */
  readonly deadDisconnects: number;
  /** Total joins and invalid frames that had to wait, see `maxJoinsPerSecond`. */
  readonly throttled: number;
}

export interface LiveWireServer<E extends EventMap> {
  /** The port actually bound (useful with `port: 0`). */
  readonly port: number;
  /**
   * Sequence and broadcast an event from the server side. The server is trusted, so a
   * `moderated` event goes out at once too. Throws a TypeError on an invalid payload.
   *
   * Resolves with the event's seq, or with 0 if the room does not exist on any server. The
   * event is then not kept. Rejects if the adapter fails, which `onAdapterError` hears as well,
   * so a call that is not awaited cannot stop the process.
   */
  broadcast<K extends EventName<E>>(
    roomId: string,
    type: K,
    data: EventData<E, K>,
  ): Promise<number>;
  /**
   * Take members out of a room, for example a user who was banned. `matches` gets the request that
   * opened a connection, as `onJoin` does, and returns true for the ones to remove. They get
   * `join_forbidden` and do not come back by themselves. What they already sent stays.
   *
   * First change what `onJoin` answers, or they can join again. This includes clients whose join is
   * still being decided. Works on this server only, see `removePerson` for all of them. Returns
   * how many connections were removed.
   */
  removeMembers(roomId: string, matches: (request: IncomingMessage) => boolean): number;
  /**
   * Take a person out of a room on every server that shares the adapter, for example after a ban.
   * `person` is the name that the option `identify` gives their connections. Otherwise it works as
   * `removeMembers`: first change what `onJoin` answers, on all servers.
   *
   * They are out on this server when the call returns, and on the others a moment later. A server
   * that has lost its connection to Redis or NATS removes them when it is back. Rejects if this
   * server cannot tell the others, which `onAdapterError` hears as well. Then call it again.
   */
  removePerson(roomId: string, person: string): Promise<void>;
  /** Number of connections currently in a room, on this server only. */
  roomSize(roomId: string): number;
  /** Reads every connection, so call it when scraping metrics and not per event. */
  metrics(): LiveWireMetrics;
  close(): Promise<void>;
}

type JoinMessage = Extract<RawClientMessage, { kind: "join" }>;
type ModerateMessage = Extract<RawClientMessage, { kind: "moderate" }>;

/** How often to forget the people that `limitBy` named and that are gone. */
const SWEEP_LIMITS_MS = 60_000;

/** How often to tell other servers what people have emitted here. */
const SHARE_USAGE_MS = 100;

/** What a client reads after `removeMembers` or `removePerson`. */
const REMOVED = "Removed from this room";

/** The longest wait a Node timer can do. It turns anything above into 1 ms. */
const MAX_TIMER_MS = 2 ** 31 - 1;

interface Connection {
  readonly outbox: Outbox;
  readonly rooms: Set<string>;
  readonly request: IncomingMessage;
  /** The join that is being decided. There is one at most, because frames wait for each other. */
  joining: JoinInProgress | undefined;
  /**
   * By room, this connection's events that wait for a moderator: from the id in the queue to the
   * id that the client gave its emit. Forgotten when it leaves the room.
   */
  readonly awaiting: Map<string, Map<string, string>>;
}

interface JoinInProgress {
  readonly roomId: string;
  /** Set by `removeMembers`. The client has been told, so the join just ends. */
  isRevoked: boolean;
  /** Whom `removePerson` took out of the room since. `onJoin` may not know yet who this is. */
  readonly removed: Set<string>;
}

/**
 * Start a live-wire server. Resolves once it is listening.
 *
 * Scope today: rooms, join and leave, validated emits, per-room sequenced fan-out, replay
 * on rejoin, back-pressure, authorization hooks, a moderation queue, and adapters that share
 * rooms between servers.
 */
export async function createLiveWireServer<E extends EventMap>(
  options: LiveWireServerOptions<E>,
): Promise<LiveWireServer<E>> {
  const {
    events,
    maxPayloadBytes = 64 * 1024,
    maxRoomsPerConnection = 32,
    maxEmitsPerSecond = 20,
    maxJoinsPerSecond = 10,
    maxInvalidFramesPerSecond = 10,
    replayBufferSize = 1000,
    roomGraceMs = 30_000,
    highWaterMarkBytes = 1024 * 1024,
    heartbeatMs = 30_000,
    maxPendingPerRoom = 1000,
    maxEmitsPerMinute = {},
    limitBy,
    identify,
    onJoin,
    onEmit,
    onModeration,
    onHookError = (error) => console.error("live-wire: a hook failed", error),
    adapter: createAdapter = (context) => new MemoryAdapter(context),
    onAdapterError = (error) => console.error("live-wire: the adapter failed", error),
    now = Date.now,
  } = options;
  // Zero or NaN would quietly turn a limit off: `ws` reads maxPayload 0 as "no limit".
  const limits = {
    maxPayloadBytes,
    maxRoomsPerConnection,
    maxEmitsPerSecond,
    maxJoinsPerSecond,
    maxInvalidFramesPerSecond,
    highWaterMarkBytes,
    maxPendingPerRoom,
  };
  for (const [name, value] of Object.entries(limits)) {
    if (!Number.isInteger(value) || value < 1) {
      throw new RangeError(`${name} must be a positive integer, got ${value}`);
    }
  }

  if (!Number.isInteger(heartbeatMs) || heartbeatMs < 1 || heartbeatMs > MAX_TIMER_MS) {
    throw new RangeError(`heartbeatMs must be 1 to ${MAX_TIMER_MS}, got ${heartbeatMs}`);
  }

  const perMinute = new Map<string, number>();
  for (const [name, value] of Object.entries<number | undefined>(maxEmitsPerMinute)) {
    if (!events.has(name)) throw new TypeError(`maxEmitsPerMinute: unknown event "${name}"`);
    if (value === undefined) continue;
    if (!Number.isInteger(value) || value < 1) {
      throw new RangeError(`maxEmitsPerMinute.${name} must be a positive integer, got ${value}`);
    }
    perMinute.set(name, value);
  }

  const moderated = events.names.filter((name) => events.moderated(name));
  if (moderated.length > 0 && !onJoin) {
    // Every such event would wait forever, which is better found now than during the event.
    throw new TypeError(`"${moderated[0]}" is moderated, so onJoin has to name the moderators`);
  }

  const emitLimits = new EmitLimits(maxEmitsPerSecond, perMinute);
  const connections = new Set<Connection>();
  /** Until the adapter is there, nobody is connected and there is nobody to remove. */
  let hasAdapter = false;
  /** Set by `close`, after which failures of the adapter are expected. */
  let closing = false;
  const adapter = await createAdapter({
    replayBufferSize,
    roomGraceMs,
    maxPendingPerRoom,
    onError: (error) => {
      if (!closing) onAdapterError(error);
    },
    onUsage: (usage) => emitLimits.addUsage(parseUsage(usage)),
    onRemoval: (removal) => {
      if (hasAdapter) removePersonHere(removal);
    },
  });
  const { peers } = adapter;
  emitLimits.isShared = peers !== undefined && limitBy !== undefined;
  const rooms = new RoomRegistry<Connection>(adapter, (roomId, { members, moderators }) => ({
    onEvent({ seq, type, frame }) {
      // During a rolling deploy another server may know types that this one does not. They get
      // the default policy.
      const event = { roomId, seq, type, policy: events.delivery(type as EventName<E>), frame };
      for (const member of members) member.outbox.deliver(event);
    },
    onPending() {
      for (const moderator of moderators) moderator.outbox.continueFeeds();
    },
    onResolved(item, decision) {
      for (const moderator of moderators) moderator.outbox.resolve(roomId, item);
      const sender = item.submittedBy && connectionOf.get(item.submittedBy);
      if (sender) tellSender(sender, roomId, item.id, decision);
    },
    onReset() {
      const room = rooms.get(roomId);
      if (!room) return;
      for (const member of members) {
        sendJoined(member, room, moderators.has(member));
        sendReplayUnavailable(member, roomId, "This server lost track of the room");
      }
    },
  }));
  hasAdapter = true;
  /** Finds the sender of an event in the moderation queue, while it is connected here. */
  const connectionOf = new WeakMap<IncomingMessage, Connection>();
  const counters: DeliveryCounters = { dropped: 0, coalesced: 0, slowDisconnects: 0 };
  let deadDisconnects = 0;
  let throttled = 0;

  const socketOptions = {
    maxPayload: maxPayloadBytes,
    // Only called when the client offers subprotocols. A client that offers none is taken to
    // speak version 1, and the `v` on its frames is checked either way.
    handleProtocols: (offered: Set<string>) => selectSubprotocol(offered) ?? false,
  };
  const wss = options.server
    ? new WebSocketServer({
        ...socketOptions,
        server: options.server,
        ...(options.path ? { path: options.path } : {}),
      })
    : new WebSocketServer({
        ...socketOptions,
        port: options.port ?? 0,
        ...(options.host ? { host: options.host } : {}),
        ...(options.path ? { path: options.path } : {}),
      });

  /** Tell a member where the room stands. The first frame it gets about the room. */
  function sendJoined({ outbox }: Connection, { view }: Room<Connection>, moderates: boolean) {
    outbox.reset(view.id);
    outbox.send({
      v: PROTOCOL_VERSION,
      kind: "joined",
      roomId: view.id,
      seq: view.seq,
      epoch: view.epoch,
      ...(moderates ? { moderator: true } : {}),
    });
    if (moderates) outbox.followQueue(view.id, view.queue);
  }

  /** The moderator's decision ends the wait of whoever sent the event. */
  function tellSender(
    { awaiting, outbox }: Connection,
    roomId: string,
    id: string,
    decision: ModerationDecision | undefined,
  ): void {
    const emitId = awaiting.get(roomId)?.get(id);
    awaiting.get(roomId)?.delete(id);
    if (emitId === undefined || decision === undefined) return;
    outbox.send({ v: PROTOCOL_VERSION, kind: "decided", roomId, emitId, decision });
  }

  function removeFromRoom(connection: Connection, roomId: string): void {
    connection.awaiting.delete(roomId);
    rooms.leave(roomId, connection);
    connection.outbox.reset(roomId);
    connection.rooms.delete(roomId);
  }

  /** Refuse a join, or end a membership. The client then does not ask for the room again. */
  function shutOut(connection: Connection, roomId: string, message: string): void {
    if (connection.rooms.has(roomId)) removeFromRoom(connection, roomId);
    connection.outbox.send({
      v: PROTOCOL_VERSION,
      kind: "error",
      code: "join_forbidden",
      message,
      roomId,
    });
  }

  function sendReplayUnavailable({ outbox }: Connection, roomId: string, reason: string): void {
    outbox.send({
      v: PROTOCOL_VERSION,
      kind: "error",
      code: "replay_unavailable",
      message: `${reason}; resync from a snapshot`,
      roomId,
    });
  }

  function nameBy(option: "limitBy" | "identify", request: IncomingMessage): string | undefined {
    try {
      const person: unknown = { limitBy, identify }[option]?.(request);
      // A promise, which JavaScript lets through, would be a new person every time.
      if (person === undefined || typeof person === "string") return person;
      throw new TypeError(`${option} must return a string or undefined`);
    } catch (error) {
      onHookError(error);
      return undefined;
    }
  }

  function removeHere(roomId: string, matches: (request: IncomingMessage) => boolean): number {
    const isIn = ({ rooms, joining }: Connection) =>
      rooms.has(roomId) || joining?.roomId === roomId;
    // A closed connection is a member until the last frames it sent have been handled.
    const candidates = new Set([...(rooms.get(roomId)?.members ?? []), ...connections]);
    // Ask about all of them first, so that nobody is removed if `matches` throws. Only `true`
    // counts, because a promise, which JavaScript lets through, would remove everyone.
    const removed = [...candidates].filter((c) => isIn(c) && matches(c.request) === true);
    for (const connection of removed) {
      if (connection.joining?.roomId === roomId) connection.joining.isRevoked = true;
      shutOut(connection, roomId, REMOVED);
    }
    return removed.length;
  }

  function removePersonHere({ roomId, person }: Removal): void {
    for (const { joining } of connections) {
      if (joining?.roomId === roomId) joining.removed.add(person);
    }
    removeHere(roomId, (request) => nameBy("identify", request) === person);
  }

  /** True if the member was removed during its join. Then it has also been told. */
  function isRevoked(connection: Connection, progress: JoinInProgress): boolean {
    if (progress.isRevoked || progress.removed.size === 0) return progress.isRevoked;
    const person = nameBy("identify", connection.request);
    if (person === undefined || !progress.removed.has(person)) return false;
    progress.isRevoked = true;
    shutOut(connection, progress.roomId, REMOVED);
    return true;
  }

  function shareUsage(): void {
    for (const usage of encodeUsage(emitLimits.takeUsage())) {
      peers?.shareUsage(usage).catch((error: unknown) => {
        if (!closing) onAdapterError(error);
      });
    }
  }

  function report(roomId: string, item: Submission, at: number, step: ModerationStep): void {
    if (!onModeration) return;
    const { id, type, data, submittedBy } = item;
    // `data` was matched to `type` when it was decoded, which TypeScript cannot follow here.
    const record = { roomId, id, type, data, at, submittedBy, ...step } as ModerationRecord<E>;
    void ask(onModeration, record, onHookError);
  }

  wss.on("connection", (socket, request) => {
    // `ws` reports a frame it refuses (too large, or not valid WebSocket) as an `error`, then
    // closes this socket with the matching code. With no listener, Node would throw and one
    // bad client would take the whole server down. `close` does the cleanup.
    socket.on("error", () => {});

    if (socket.protocol === NO_COMMON_VERSION) {
      const reason = `supported versions: ${SUPPORTED_VERSIONS.join(", ")}`;
      socket.close(CLOSE_UNSUPPORTED_VERSION, reason);
      return;
    }

    const outbox = new Outbox(socket, highWaterMarkBytes, counters);
    const connection: Connection = {
      outbox,
      rooms: new Set(),
      request,
      joining: undefined,
      awaiting: new Map(),
    };
    connectionOf.set(request, connection);
    connections.add(connection);
    // A client that reconnects asks for all of its rooms at once, which must not take longer.
    const joinBurst = Math.max(maxJoinsPerSecond, maxRoomsPerConnection);
    const joinLimit = new TokenBucket(maxJoinsPerSecond, joinBurst);
    const invalidLimit = new TokenBucket(maxInvalidFramesPerSecond);
    const send = (message: RawServerMessage) => outbox.send(message);

    /** Answer a frame that failed because the adapter could not reach its shared state. */
    function adapterFailed(error: unknown, roomId: string, emitId?: string): void {
      if (closing) return;
      onAdapterError(error);
      send({
        v: PROTOCOL_VERSION,
        kind: "error",
        code: "unavailable",
        message: "The server cannot reach its shared state, so this may not have happened",
        roomId,
        ...(emitId === undefined ? {} : { emitId }),
      });
    }

    async function join(
      message: JoinMessage,
      role: "member" | "moderator",
      progress: JoinInProgress,
    ): Promise<void> {
      const { roomId, sinceSeq, epoch } = message;
      let room: Room<Connection>;
      try {
        room = await rooms.open(roomId);
      } catch (error) {
        joinFailed(error);
        return;
      }
      const { view } = room;
      // The client may have been on a server that was a moment ahead of this one. Answering from
      // here would then send it back in time, or make it resync for nothing.
      const isAhead = sinceSeq !== undefined && sinceSeq > view.seq;
      if (isAhead || (epoch !== undefined && epoch !== view.epoch)) {
        try {
          await adapter.refresh(roomId);
        } catch (error) {
          rooms.giveUp(roomId);
          joinFailed(error);
          return;
        }
      }
      if (isRevoked(connection, progress)) rooms.giveUp(roomId);
      else acceptJoin(message, room, role);
    }

    /**
     * A temporary failure, so the client must not take it for a refusal. Closing makes it try
     * again after a random wait, which is what it does for any lost connection.
     */
    function joinFailed(error: unknown): void {
      if (closing) return;
      onAdapterError(error);
      socket.close(CLOSE_TRY_AGAIN_LATER, "try again later");
    }

    function acceptJoin(
      { roomId, sinceSeq, epoch }: JoinMessage,
      room: Room<Connection>,
      role: "member" | "moderator",
    ): void {
      const { view } = room;
      rooms.enter(roomId, connection, role);
      connection.rooms.add(roomId);
      // ADR 0001: `joined` always comes first, then the replay or `replay_unavailable`.
      // Live events that arrive during the replay wait their turn in the room's buffer.
      sendJoined(connection, room, role === "moderator");
      if (sinceSeq === undefined) return;
      const missed = view.seq - sinceSeq;
      // A seq from another epoch can fit this room's range by accident. Without an epoch
      // there is only the range to go by.
      const epochChanged = epoch !== undefined && epoch !== view.epoch;
      const canReplay = !epochChanged && view.replay.canReplayAfter(sinceSeq);
      if (canReplay) outbox.replay(roomId, view.replay, sinceSeq);
      else {
        const reason = `Events after seq ${sinceSeq} cannot be replayed`;
        sendReplayUnavailable(connection, roomId, reason);
      }
      const missedSince = canReplay ? view.replay.timeOf(sinceSeq + 1) : undefined;
      options.onRejoin?.({
        roomId,
        sinceSeq,
        roomSeq: view.seq,
        epochChanged,
        missed,
        missedForMs: missedSince === undefined ? undefined : now() - missedSince,
        outcome: canReplay ? "replayed" : "unavailable",
        replayed: canReplay ? missed : 0,
        oldestSeq: view.replay.oldestSeq,
      });
    }

    /** Waits until the event has its seq, so this connection's next emit comes after it. */
    async function acceptEmit(emit: EmitMessage<E>): Promise<void> {
      const { roomId, type, data, emitId } = emit;
      const event = { type, data, ts: now() };
      try {
        if (events.moderated(type)) await submit(emit, { ...event, id: randomUUID() });
        else await adapter.append(roomId, event);
      } catch (error) {
        adapterFailed(error, roomId, emitId);
      }
    }

    async function submit(
      emit: EmitMessage<E>,
      event: Omit<Submission, "submittedBy">,
    ): Promise<void> {
      const { roomId, emitId } = emit;
      const submission = { ...event, submittedBy: request };
      // Before it is in the queue, because a moderator may be faster than the adapter's answer.
      if (emitId !== undefined) awaitDecision(roomId, event.id, emitId);
      let isQueued = false;
      try {
        isQueued = (await adapter.submit(roomId, submission)) === "queued";
      } finally {
        if (!isQueued) connection.awaiting.get(roomId)?.delete(event.id);
      }
      if (isQueued) report(roomId, submission, submission.ts, { action: "submitted" });
      else refuseEmit(emit, "queue_full", "Too many events wait for a moderator in this room");
    }

    function awaitDecision(roomId: string, id: string, emitId: string): void {
      const inRoom = connection.awaiting.get(roomId) ?? new Map<string, string>();
      connection.awaiting.set(roomId, inRoom.set(id, emitId));
    }

    function refuseEmit(
      { roomId, emitId }: EmitMessage<E>,
      code: ErrorCode,
      message: string,
    ): void {
      send({
        v: PROTOCOL_VERSION,
        kind: "error",
        code,
        message,
        roomId,
        ...(emitId === undefined ? {} : { emitId }),
      });
    }

    async function decide({ roomId, id, decision }: ModerateMessage): Promise<void> {
      const refuse = (code: "moderate_forbidden" | "not_pending", reason: string) =>
        send({ v: PROTOCOL_VERSION, kind: "error", code, message: reason, roomId });

      const room = rooms.get(roomId);
      if (!room?.moderators.has(connection)) {
        refuse("moderate_forbidden", "Only a moderator of this room may do that");
        return;
      }
      const item = room.view.queue.get(id);
      const at = now();
      let step: ModerationStep | undefined;
      try {
        // Another moderator may be faster, also on another server. The adapter lets only one win.
        if (item && decision === "approve") {
          const seq = await adapter.approve(roomId, item, at);
          if (seq !== undefined) step = { action: "approved", decidedBy: request, seq };
        } else if (item && (await adapter.reject(roomId, item))) {
          step = { action: "rejected", decidedBy: request };
        }
      } catch (error) {
        adapterFailed(error, roomId);
        return;
      }
      if (item && step) report(roomId, item, at, step);
      else refuse("not_pending", "This event has already been decided, or the queue was lost");
    }

    /**
     * Do something once the limit allows it. Nothing more is read from this connection until
     * then, so a client that floods the server slows down itself and nobody else.
     */
    function paced(limit: TokenBucket, action: () => void | Promise<void>): void | Promise<void> {
      const waitMs = limit.reserve();
      if (waitMs === 0) return action();
      // Nobody is there to wait for the answer. Waiting anyway would keep a closed connection in its
      // rooms, and not waiting would let a flooder skip the limit by hanging up.
      if (socket.readyState !== socket.OPEN) return;
      throttled += 1;
      return sleep(waitMs, undefined, { ref: false }).then(() => {
        if (socket.readyState === socket.OPEN) return action();
      });
    }

    function refuseFrame({ code, message, roomId, emitId }: DecodeError): void | Promise<void> {
      return paced(invalidLimit, () =>
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code,
          message,
          ...(roomId === undefined ? {} : { roomId }),
          ...(emitId === undefined ? {} : { emitId }),
        }),
      );
    }

    function refuseOutsider(emit: EmitMessage<E>): void {
      refuseEmit(emit, "not_in_room", "Join a room before emitting to it");
    }

    function handleJoin(message: JoinMessage): void | Promise<void> {
      const { roomId } = message;
      if (!connection.rooms.has(roomId) && connection.rooms.size >= maxRoomsPerConnection) {
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code: "too_many_rooms",
          message: `A connection may join at most ${maxRoomsPerConnection} rooms`,
          roomId,
        });
        return;
      }
      const progress: JoinInProgress = { roomId, isRevoked: false, removed: new Set() };
      connection.joining = progress;
      return decideJoin(message, progress).finally(() => {
        connection.joining = undefined;
      });
    }

    async function decideJoin(message: JoinMessage, progress: JoinInProgress): Promise<void> {
      const { roomId } = message;
      const verdict = onJoin ? await ask(onJoin, { request, roomId }, onHookError) : true;
      if (isRevoked(connection, progress)) return;
      if (verdict === true) await join(message, "member", progress);
      else if (verdict === "moderator") await join(message, "moderator", progress);
      // A member may be asking for a replay. A refusal then takes it out of the room, so both
      // ends agree that a refused client is not in it.
      else shutOut(connection, roomId, "Not allowed to join this room");
    }

    function handleFrame(raw: RawData, isBinary: boolean): void | Promise<void> {
      if (isBinary) {
        const message = "Binary frames are not supported yet";
        return refuseFrame({ code: "invalid_envelope", message });
      }

      const decoded = decodeClientMessage(events, raw.toString());
      if (!decoded.ok) return refuseFrame(decoded.error);

      const message = decoded.value;
      switch (message.kind) {
        case "join":
          return paced(joinLimit, () => handleJoin(message));
        case "leave": {
          removeFromRoom(connection, message.roomId);
          send({ v: PROTOCOL_VERSION, kind: "left", roomId: message.roomId });
          return;
        }
        case "emit": {
          // First, so that a flood costs as little as possible and never reaches a hook.
          const overLimit = emitLimits.take(connection, nameBy("limitBy", request), message.type);
          if (overLimit) {
            const most =
              overLimit === "second"
                ? `${maxEmitsPerSecond} events per second`
                : `${perMinute.get(message.type)} "${message.type}" events per minute`;
            return refuseEmit(message, "rate_limited", `You may emit at most ${most}`);
          }
          if (!connection.rooms.has(message.roomId)) return refuseOutsider(message);
          if (!onEmit) return acceptEmit(message);
          const { roomId, type, data } = message;
          // The decoder has matched `data` to `type`, which TypeScript cannot follow for a
          // registry it does not know yet.
          const attempt = { request, roomId, type, data } as EmitAttempt<E>;
          return ask(onEmit, attempt, onHookError).then((verdict) => {
            // `removeMembers` may have been faster than the hook.
            if (!connection.rooms.has(roomId)) return refuseOutsider(message);
            if (verdict === true) return acceptEmit(message);
            refuseEmit(message, "emit_forbidden", `Not allowed to emit "${type}" in this room`);
          });
        }
        case "moderate":
          return decide(message);
        case "ping":
          send({ v: PROTOCOL_VERSION, kind: "pong" });
          return;
      }
    }

    const inbox = new Inbox(socket);
    const heartbeat = new Heartbeat(socket, heartbeatMs, () => {
      deadDisconnects += 1;
      // Not `close`, which waits for an answer that will not come.
      socket.terminate();
    });
    socket.on("message", (raw, isBinary) => inbox.push(() => handleFrame(raw, isBinary)));

    socket.on("close", () => {
      heartbeat.stop();
      connections.delete(connection);
      // In line behind the frames that came first. An emit the client sent before it left still
      // counts, and a join still waiting for its hook cannot add a closed connection for good.
      inbox.push(() => {
        for (const roomId of connection.rooms) rooms.leave(roomId, connection);
        connection.rooms.clear();
      });
    });
  });

  if (!options.server) {
    try {
      await new Promise<void>((resolve, reject) => {
        wss.once("listening", resolve);
        wss.once("error", reject);
      });
    } catch (error) {
      await adapter.close();
      throw error;
    }
  }

  const sweep = setInterval(() => emitLimits.sweep(), SWEEP_LIMITS_MS).unref();
  const sharing = emitLimits.isShared ? setInterval(shareUsage, SHARE_USAGE_MS).unref() : undefined;

  const address = (options.server?.address() ?? wss.address()) as AddressInfo | string | null;
  const port = typeof address === "object" && address ? address.port : 0;

  return {
    port,
    broadcast(roomId, type, data) {
      const payload = events.parse(type, data);
      if (!payload.ok) throw new TypeError(`Invalid payload for "${type}": ${payload.message}`);
      const appended = adapter.append(roomId, { type, data: payload.data, ts: now() });
      appended.catch((error: unknown) => {
        if (!closing) onAdapterError(error);
      });
      return appended;
    },
    removeMembers: removeHere,
    removePerson(roomId, person) {
      if (!identify) throw new TypeError("removePerson needs the option identify");
      if (!person) throw new TypeError("removePerson needs the name of a person");
      removePersonHere({ roomId, person });
      const told = Promise.resolve(peers?.remove({ roomId, person }));
      told.catch((error: unknown) => {
        if (!closing) onAdapterError(error);
      });
      return told;
    },
    roomSize(roomId) {
      return rooms.size(roomId);
    },
    metrics() {
      let slowConnections = 0;
      let bufferedBytes = 0;
      let maxBufferedBytes = 0;
      for (const { outbox } of connections) {
        if (outbox.slow) slowConnections += 1;
        bufferedBytes += outbox.bufferedBytes;
        maxBufferedBytes = Math.max(maxBufferedBytes, outbox.bufferedBytes);
      }
      return {
        connections: connections.size,
        slowConnections,
        bufferedBytes,
        maxBufferedBytes,
        ...counters,
        deadDisconnects,
        throttled,
      };
    },
    async close() {
      closing = true;
      clearInterval(sweep);
      clearInterval(sharing);
      rooms.clear();
      for (const client of wss.clients) client.terminate();
      try {
        await new Promise<void>((resolve, reject) => {
          wss.close((error) => (error ? reject(error) : resolve()));
        });
      } finally {
        await adapter.close();
      }
    },
  };
}
