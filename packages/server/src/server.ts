import type { Server as HttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import {
  CLOSE_UNSUPPORTED_VERSION,
  decodeClientMessage,
  type EmitMessage,
  type EventData,
  type EventMap,
  type EventName,
  type EventRegistry,
  encode,
  NO_COMMON_VERSION,
  PROTOCOL_VERSION,
  type RawClientMessage,
  type RawServerMessage,
  SUPPORTED_VERSIONS,
  selectSubprotocol,
} from "@live-wire/core";
import { type RawData, WebSocketServer } from "ws";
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
import type { PendingItem } from "./moderation-queue.ts";
import { type DeliveryCounters, Outbox } from "./outbox.ts";
import { RoomRegistry } from "./rooms.ts";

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
  /** Event frames each room keeps for replay on rejoin. Defaults to 1,000. */
  readonly replayBufferSize?: number;
  /** How long an emptied room keeps its seq and replay buffer, in ms. Defaults to 30 seconds. */
  readonly roomGraceMs?: number;
  /**
   * Bytes that may wait for one connection before it counts as slow and each event's
   * delivery policy applies. Defaults to 1 MiB. Keep it above the largest burst you send in
   * one go, or healthy clients will look slow too.
   */
  readonly highWaterMarkBytes?: number;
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
   * or `onEmit` the attempt is refused, and the client is not told why. Defaults to
   * `console.error`. Do not throw from it.
   */
  readonly onHookError?: (error: unknown) => void;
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
}

export interface LiveWireServer<E extends EventMap> {
  /** The port actually bound (useful with `port: 0`). */
  readonly port: number;
  /**
   * Sequence and broadcast an event from the server side. Returns the assigned seq. The server
   * is trusted, so a `moderated` event goes out at once too.
   */
  broadcast<K extends EventName<E>>(roomId: string, type: K, data: EventData<E, K>): number;
  /** Number of connections currently in a room. */
  roomSize(roomId: string): number;
  /** Reads every connection, so call it when scraping metrics and not per event. */
  metrics(): LiveWireMetrics;
  close(): Promise<void>;
}

interface Connection {
  readonly outbox: Outbox;
  readonly rooms: Set<string>;
}

/**
 * Start a live-wire server. Resolves once it is listening.
 *
 * Scope today: rooms, join and leave, validated emits, per-room sequenced fan-out, replay
 * on rejoin, back-pressure, authorization hooks and a moderation queue. Horizontal scaling is
 * tracked in ROADMAP.md.
 */
export async function createLiveWireServer<E extends EventMap>(
  options: LiveWireServerOptions<E>,
): Promise<LiveWireServer<E>> {
  const {
    events,
    maxPayloadBytes = 64 * 1024,
    maxRoomsPerConnection = 32,
    replayBufferSize = 1000,
    roomGraceMs = 30_000,
    highWaterMarkBytes = 1024 * 1024,
    maxPendingPerRoom = 1000,
    onJoin,
    onEmit,
    onModeration,
    onHookError = (error) => console.error("live-wire: a hook failed", error),
    now = Date.now,
  } = options;
  // Zero or NaN would quietly turn a limit off: `ws` reads maxPayload 0 as "no limit".
  const limits = {
    maxPayloadBytes,
    maxRoomsPerConnection,
    highWaterMarkBytes,
    maxPendingPerRoom,
  };
  for (const [name, value] of Object.entries(limits)) {
    if (!Number.isInteger(value) || value < 1) {
      throw new RangeError(`${name} must be a positive integer, got ${value}`);
    }
  }

  const moderated = events.names.filter((name) => events.moderated(name));
  if (moderated.length > 0 && !onJoin) {
    // Every such event would wait forever, which is better found now than during the event.
    throw new TypeError(`"${moderated[0]}" is moderated, so onJoin has to name the moderators`);
  }

  const rooms = new RoomRegistry<Connection>({
    replayBufferSize,
    graceMs: roomGraceMs,
    maxPendingPerRoom,
  });
  const connections = new Set<Connection>();
  const counters: DeliveryCounters = { dropped: 0, coalesced: 0, slowDisconnects: 0 };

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

  function fanOut(roomId: string, type: EventName<E>, data: unknown): number {
    const room = rooms.get(roomId);
    if (!room) return 0;
    const seq = rooms.nextSeq(room);
    const ts = now();
    const frame = encode({ v: PROTOCOL_VERSION, kind: "event", roomId, seq, ts, type, data });
    room.replay.push(seq, frame, ts);
    const event = { roomId, seq, type, policy: events.delivery(type), frame };
    for (const member of room.members) member.outbox.deliver(event);
    return seq;
  }

  function report(roomId: string, item: PendingItem, at: number, step: ModerationStep): void {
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
    const connection: Connection = { outbox, rooms: new Set() };
    connections.add(connection);
    const send = (message: RawServerMessage) => outbox.send(message);

    function removeFromRoom(roomId: string): void {
      rooms.leave(roomId, connection);
      outbox.reset(roomId);
      connection.rooms.delete(roomId);
    }

    function acceptJoin(
      message: Extract<RawClientMessage, { kind: "join" }>,
      role: "member" | "moderator",
    ): void {
      const room = rooms.join(message.roomId, connection, role);
      connection.rooms.add(message.roomId);
      // ADR 0001: `joined` always comes first, then the replay or `replay_unavailable`.
      // Live events that arrive during the replay wait their turn in the room's buffer.
      outbox.reset(room.id);
      send({
        v: PROTOCOL_VERSION,
        kind: "joined",
        roomId: room.id,
        seq: room.seq,
        epoch: room.epoch,
        ...(role === "moderator" ? { moderator: true } : {}),
      });
      if (role === "moderator") outbox.followQueue(room.id, room.queue);
      if (message.sinceSeq === undefined) return;
      const missed = room.seq - message.sinceSeq;
      // A seq from another epoch can fit this room's range by accident. Without an epoch
      // there is only the range to go by.
      const epochChanged = message.epoch !== undefined && message.epoch !== room.epoch;
      const canReplay = !epochChanged && room.replay.canReplayAfter(message.sinceSeq);
      if (canReplay) {
        outbox.replay(room.id, room.replay, message.sinceSeq);
      } else {
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code: "replay_unavailable",
          message: `Events after seq ${message.sinceSeq} cannot be replayed; resync from a snapshot`,
          roomId: room.id,
        });
      }
      const missedSince = canReplay ? room.replay.timeOf(message.sinceSeq + 1) : undefined;
      options.onRejoin?.({
        roomId: room.id,
        sinceSeq: message.sinceSeq,
        roomSeq: room.seq,
        epochChanged,
        missed,
        missedForMs: missedSince === undefined ? undefined : now() - missedSince,
        outcome: canReplay ? "replayed" : "unavailable",
        replayed: canReplay ? missed : 0,
        oldestSeq: room.replay.oldestSeq,
      });
    }

    function acceptEmit(message: EmitMessage<E>): void {
      const { roomId, type, data } = message;
      if (events.moderated(type)) submit(roomId, type, data);
      else fanOut(roomId, type, data);
    }

    function submit(roomId: string, type: EventName<E>, data: unknown): void {
      const room = rooms.get(roomId);
      if (!room) return;
      const item = room.queue.add({ type, data, ts: now(), submittedBy: request });
      if (!item) {
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code: "queue_full",
          message: "Too many events are waiting for a moderator in this room",
          roomId,
        });
        return;
      }
      report(roomId, item, item.ts, { action: "submitted" });
      for (const moderator of room.moderators) moderator.outbox.continueFeeds();
    }

    function decide(message: Extract<RawClientMessage, { kind: "moderate" }>): void {
      const { roomId, id, decision } = message;
      const refuse = (code: "moderate_forbidden" | "not_pending", reason: string) =>
        send({ v: PROTOCOL_VERSION, kind: "error", code, message: reason, roomId });

      const room = rooms.get(roomId);
      if (!room?.moderators.has(connection)) {
        refuse("moderate_forbidden", "Only a moderator of this room may do that");
        return;
      }
      // Taking it out first means that of two moderators only one can decide.
      const item = room.queue.take(id);
      if (!item) {
        refuse("not_pending", "This event has already been decided, or the queue was lost");
        return;
      }
      if (decision === "approve") {
        // The queue holds only what `submit` put in, so the type is one of this registry's.
        const seq = fanOut(roomId, item.type as EventName<E>, item.data);
        report(roomId, item, now(), { action: "approved", decidedBy: request, seq });
      } else {
        report(roomId, item, now(), { action: "rejected", decidedBy: request });
      }
      for (const moderator of room.moderators) moderator.outbox.resolve(roomId, item);
    }

    function handleFrame(raw: RawData, isBinary: boolean): void | Promise<void> {
      if (isBinary) {
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code: "invalid_envelope",
          message: "Binary frames are not supported yet",
        });
        return;
      }

      const decoded = decodeClientMessage(events, raw.toString());
      if (!decoded.ok) {
        const { code, message, roomId } = decoded.error;
        send({
          v: PROTOCOL_VERSION,
          kind: "error",
          code,
          message,
          ...(roomId === undefined ? {} : { roomId }),
        });
        return;
      }

      const message = decoded.value;
      switch (message.kind) {
        case "join": {
          if (
            !connection.rooms.has(message.roomId) &&
            connection.rooms.size >= maxRoomsPerConnection
          ) {
            send({
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "too_many_rooms",
              message: `A connection may join at most ${maxRoomsPerConnection} rooms`,
              roomId: message.roomId,
            });
            return;
          }
          if (!onJoin) return acceptJoin(message, "member");
          const { roomId } = message;
          return ask(onJoin, { request, roomId }, onHookError).then((verdict) => {
            if (verdict === true) return acceptJoin(message, "member");
            if (verdict === "moderator") return acceptJoin(message, "moderator");
            // A member may be asking for a replay. A refusal then takes it out of the room, so
            // both ends agree that a refused client is not in it.
            if (connection.rooms.has(roomId)) removeFromRoom(roomId);
            send({
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "join_forbidden",
              message: "Not allowed to join this room",
              roomId,
            });
          });
        }
        case "leave": {
          removeFromRoom(message.roomId);
          send({ v: PROTOCOL_VERSION, kind: "left", roomId: message.roomId });
          return;
        }
        case "emit": {
          if (!connection.rooms.has(message.roomId)) {
            send({
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "not_in_room",
              message: "Join a room before emitting to it",
              roomId: message.roomId,
            });
            return;
          }
          if (!onEmit) return acceptEmit(message);
          const { roomId, type, data } = message;
          // The decoder has matched `data` to `type`, which TypeScript cannot follow for a
          // registry it does not know yet.
          const attempt = { request, roomId, type, data } as EmitAttempt<E>;
          return ask(onEmit, attempt, onHookError).then((verdict) => {
            if (verdict === true) return acceptEmit(message);
            send({
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "emit_forbidden",
              message: `Not allowed to emit "${type}" in this room`,
              roomId,
            });
          });
        }
        case "moderate":
          decide(message);
          return;
      }
    }

    const inbox = new Inbox(socket);
    socket.on("message", (raw, isBinary) => inbox.push(() => handleFrame(raw, isBinary)));

    socket.on("close", () => {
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
    await new Promise<void>((resolve, reject) => {
      wss.once("listening", resolve);
      wss.once("error", reject);
    });
  }

  const address = (options.server?.address() ?? wss.address()) as AddressInfo | string | null;
  const port = typeof address === "object" && address ? address.port : 0;

  return {
    port,
    broadcast(roomId, type, data) {
      const payload = events.parse(type, data);
      if (!payload.ok) throw new TypeError(`Invalid payload for "${type}": ${payload.message}`);
      return fanOut(roomId, type, payload.data);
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
      };
    },
    close() {
      return new Promise<void>((resolve, reject) => {
        rooms.clear();
        for (const client of wss.clients) client.terminate();
        wss.close((error) => (error ? reject(error) : resolve()));
      });
    },
  };
}
