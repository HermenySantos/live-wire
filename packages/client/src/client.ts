import {
  clientMessageSchema,
  type DecodeError,
  decodeServerMessage,
  describeIssues,
  type ErrorCode,
  type EventData,
  type EventEnvelope,
  type EventInput,
  type EventMap,
  type EventName,
  type EventRegistry,
  encode,
  type ModerationDecision,
  type PendingEnvelope,
  PROTOCOL_VERSION,
  type RawClientMessage,
  roomIdSchema,
  SUPPORTED_VERSIONS,
} from "@live-wire/core";
import type { BackoffOptions } from "./backoff.ts";
import { type ConnectionStatus, openConnection, type WebSocketConstructor } from "./connection.ts";

/** Timing of reconnect attempts. See `backoffDelay` for how the wait is picked. */
export type ReconnectOptions = Partial<BackoffOptions>;

export interface LiveWireClientOptions<E extends EventMap> {
  readonly url: string;
  /** The same registry the server was created with. */
  readonly events: EventRegistry<E>;
  /** Defaults to `globalThis.WebSocket`. Pass `ws` when running in Node 20. */
  readonly WebSocket?: WebSocketConstructor;
  /**
   * Reconnects by default, waiting up to 1 second before the first retry and up to 10
   * seconds later on, with no limit on attempts. Pass `false` to stay closed after a drop.
   */
  readonly reconnect?: ReconnectOptions | false;
  /**
   * After this long without a word from the server, in ms, ask whether it is still there. If
   * nothing comes for as long again, drop the connection and reconnect. Defaults to 15 seconds,
   * so a connection that died silently is replaced after 30. Keep it above the time your
   * server's `onJoin` and `onEmit` may take, because it does not answer while they run.
   */
  readonly heartbeatMs?: number;
}

export interface EventMeta {
  readonly roomId: string;
  readonly seq: number;
  readonly ts: number;
}

export type EventHandler<E extends EventMap, K extends EventName<E>> = (
  data: EventData<E, K>,
  meta: EventMeta,
) => void;

export interface LiveWireError {
  /**
   * `decode_failed` is raised by this client. `frame_too_large` means the server dropped the
   * connection over an emit above its size limit: the emit is lost, and the client reconnects.
   * `unsupported_version` means the server cannot
   * talk to it, and the client has closed: ask the user to reload. Every other code answers
   * something this client sent.
   */
  readonly code: ErrorCode | "decode_failed" | "frame_too_large";
  /** Why a frame could not be decoded. Only set with `decode_failed`. */
  readonly reason?: DecodeError["code"];
  readonly message: string;
  readonly roomId?: string;
  /**
   * Which emit was refused, as `emit` returned it. Not set for other errors, for
   * `frame_too_large`, or by a server older than 0.2.
   */
  readonly emitId?: string;
}

/** What a moderator decided about an event that this client sent. */
export interface EmitDecision {
  readonly roomId: string;
  /** What `emit` returned. */
  readonly emitId: string;
  readonly decision: ModerationDecision;
}

export interface JoinOptions {
  /**
   * Ask the server to replay every event after this seq, for example the seq of an app
   * snapshot. Only used for a room this client is not already tracking: a tracked room
   * always rejoins from its own `lastSeq`, so a lower value cannot cause duplicates.
   */
  readonly sinceSeq?: number;
  /**
   * The room epoch `sinceSeq` belongs to, from `client.epoch(roomId)`. Save the two together.
   * Without it, a `sinceSeq` from before a server restart can pass for a current one and
   * events are missed with no resync.
   */
  readonly epoch?: string;
}

/** The server could not replay the events a rejoin asked for. */
export interface ResyncNeeded {
  readonly roomId: string;
  /** The room's seq when the join was accepted. Live events continue after it. */
  readonly seq: number;
}

/** An event that waits for a moderator. Checking `type` narrows `data`. */
export type PendingEvent<E extends EventMap> = {
  [K in EventName<E>]: {
    readonly id: string;
    /** Server time in epoch milliseconds when the event entered the queue. */
    readonly ts: number;
    readonly type: K;
    readonly data: EventData<E, K>;
  };
}[EventName<E>];

/** A room's moderation queue as this client knows it. */
export interface PendingQueue<E extends EventMap> {
  readonly roomId: string;
  /** Everything that waits, oldest first. A new array on every change. */
  readonly items: readonly PendingEvent<E>[];
}

export interface LiveWireClient<E extends EventMap> {
  /**
   * Resolves the first time the connection opens, however many attempts that takes. Rejects
   * if the client closes before then.
   */
  readonly ready: Promise<void>;
  readonly status: ConnectionStatus;
  /** Called on every status change. Returns an unsubscribe function. */
  onStatus(handler: (status: ConnectionStatus) => void): () => void;
  /**
   * Join a room. Resolves with the room's current seq once the server confirms.
   * Rejoining a room the client already tracks sends its `lastSeq`, so the server replays
   * whatever was missed. See ADR 0001, "Ordering and replay".
   *
   * The client stays in the room across reconnects until `leave`. A join made while offline
   * is sent once the connection opens. Rejects if the server refuses, or if the
   * client closes, or leaves and loses the connection, before the server confirms. Rejects
   * with a TypeError, without asking the server, if the room id or options are not valid.
   */
  join(roomId: string, options?: JoinOptions): Promise<{ seq: number }>;
  /** Throws a TypeError on an invalid room id. */
  leave(roomId: string): void;
  /**
   * Validate locally, then send. Throws a TypeError on an invalid room id or payload, and an Error
   * while the connection is not open: emits are never queued, so the app decides whether a
   * late one still makes sense.
   *
   * Returns an id for this emit, which `onDecision` and `onError` name in their answers.
   */
  emit<K extends EventName<E>>(roomId: string, type: K, data: EventInput<E, K>): string;
  /** Subscribe to one event type. Returns an unsubscribe function. */
  on<K extends EventName<E>>(type: K, handler: EventHandler<E, K>): () => void;
  onError(handler: (error: LiveWireError) => void): () => void;
  /**
   * Called when a moderator approves or rejects an event that this client sent. An approved event
   * also arrives through `on`, just before this. Returns an unsubscribe function.
   *
   * There is no answer if this client left the room or lost its connection while the event waited,
   * so do not let anything depend on one.
   */
  onDecision(handler: (decision: EmitDecision) => void): () => void;
  /**
   * Called when a rejoin cannot be replayed (`replay_unavailable`). The app should reload
   * the room's state from a snapshot at least as fresh as `seq`. Events after `seq` keep
   * arriving and are delivered as usual. Returns an unsubscribe function.
   */
  onResync(handler: (resync: ResyncNeeded) => void): () => void;
  /**
   * Whether the server made this client a moderator of the room when it last joined. It can
   * change on a reconnect, and is false after `leave`.
   */
  isModerator(roomId: string): boolean;
  /**
   * What waits in the room's moderation queue now, oldest first, or undefined if this client is
   * not a moderator there. The same array until the queue changes, so it can be compared.
   */
  pending(roomId: string): readonly PendingEvent<E>[] | undefined;
  /**
   * Called with the room's whole moderation queue on every change, for moderators only. After
   * a join or reconnect the queue is empty first and then fills up one event at a time, so
   * draw at most once per frame. Returns an unsubscribe function.
   */
  onPending(handler: (queue: PendingQueue<E>) => void): () => void;
  /**
   * Let a pending event through. It gets its place in the room now and reaches every member,
   * and leaves `onPending` once the server has agreed. If another moderator was
   * faster, `onError` gets `not_pending`. Throws while the connection is not open, like `emit`.
   */
  approve(roomId: string, id: string): void;
  /** Drop a pending event. Its sender is told, see `onDecision`. Otherwise the same as `approve`. */
  reject(roomId: string, id: string): void;
  /** Highest seq seen for a room, or 0. Used for gap detection and replay. */
  lastSeq(roomId: string): number;
  /**
   * Which run of the room's seq counter `lastSeq` belongs to, or undefined before the first
   * join is confirmed. Rejoins send it automatically. You only need it to save a position
   * for `join(roomId, { sinceSeq, epoch })` in a new client.
   */
  epoch(roomId: string): string | undefined;
  /** Close for good. Stops reconnecting and rejects joins still waiting for an answer. */
  close(): void;
}

interface JoinWaiter {
  resolve(result: { seq: number }): void;
  reject(reason: Error): void;
}

function toText(data: unknown): string {
  if (typeof data === "string") return data;
  if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
    return new TextDecoder().decode(data);
  }
  return String(data);
}

function assertRoomId(roomId: string): void {
  const valid = roomIdSchema.safeParse(roomId);
  if (!valid.success) throw new TypeError(`Invalid room id: ${describeIssues(valid.error)}`);
}

function leftBeforeJoined(roomId: string): Error {
  return new Error(`Left room "${roomId}" before the join was confirmed`);
}

export function createLiveWireClient<E extends EventMap>(
  options: LiveWireClientOptions<E>,
): LiveWireClient<E> {
  const { events, url, reconnect = {}, heartbeatMs = 15_000 } = options;
  const Ctor =
    options.WebSocket ??
    (globalThis as { WebSocket?: WebSocketConstructor }).WebSocket ??
    undefined;
  if (!Ctor) {
    throw new Error("No WebSocket implementation found. Pass one via options.WebSocket.");
  }

  // A timer turns anything above 2^31 - 1 into no wait at all.
  if (!Number.isInteger(heartbeatMs) || heartbeatMs < 1 || heartbeatMs >= 2 ** 31) {
    throw new RangeError(`heartbeatMs must be 1 to ${2 ** 31 - 1}, got ${heartbeatMs}`);
  }

  const handlers = new Map<string, Set<(data: unknown, meta: EventMeta) => void>>();
  const errorHandlers = new Set<(error: LiveWireError) => void>();
  const resyncHandlers = new Set<(resync: ResyncNeeded) => void>();
  const decisionHandlers = new Set<(decision: EmitDecision) => void>();
  const statusHandlers = new Set<(status: ConnectionStatus) => void>();
  const pendingJoins = new Map<string, JoinWaiter[]>();
  /** Rooms the app has joined and not left. Rejoined every time the connection opens. */
  const wantedRooms = new Set<string>();
  /** Rooms left on this connection, with how many `left` answers are still to come. */
  const leaving = new Map<string, number>();
  const seqByRoom = new Map<string, number>();
  /** The epoch each seq in `seqByRoom` was issued under. */
  const epochByRoom = new Map<string, string>();
  /** The seq from the latest `joined` per room, so `replay_unavailable` knows where live resumes. */
  const joinedSeqByRoom = new Map<string, number>();
  /** The moderation queue of each room this client moderates, oldest first. Never mutated. */
  const pendingByRoom = new Map<string, readonly PendingEvent<E>[]>();
  const pendingHandlers = new Set<(queue: PendingQueue<E>) => void>();
  /** Rooms with a gap-triggered rejoin in flight, so a burst of gaps sends one request. */
  const replaying = new Set<string>();

  /** Counts on across reconnects, so an id never names two emits of this client. */
  let emits = 0;

  /** Why the client is, or would be, closed. Joins and `ready` reject with it. */
  let closeReason = `live-wire client closed (${url})`;

  let markReady: () => void;
  let failReady: (reason: Error) => void;
  const ready = new Promise<void>((resolve, reject) => {
    markReady = resolve;
    failReady = reject;
  });
  // Avoid an unhandled rejection if the caller never awaits `ready`.
  ready.catch(() => {});

  const connection = openConnection({
    url,
    WebSocket: Ctor,
    backoff: reconnect && {
      baseDelayMs: reconnect.baseDelayMs ?? 1000,
      maxDelayMs: reconnect.maxDelayMs ?? 10_000,
    },
    heartbeatMs,
    ping: encode({ v: PROTOCOL_VERSION, kind: "ping" }),
    onMessage: handleMessage,
    onStatus: handleStatus,
    onFrameTooLarge: () =>
      reportError({
        code: "frame_too_large",
        message: "The server closed the connection because an emit was over its frame size limit",
      }),
    onUnsupportedVersion: handleUnsupportedVersion,
  });

  function handleUnsupportedVersion(): void {
    const spoken = SUPPORTED_VERSIONS.join(", ");
    closeReason = `The server does not support this client's protocol version (${spoken})`;
    reportError({ code: "unsupported_version", message: closeReason });
  }

  function handleStatus(status: ConnectionStatus): void {
    switch (status.state) {
      case "open":
        // Rejoin before the app hears about it, so an emit from a status handler reaches the
        // server after the join it depends on.
        for (const roomId of wantedRooms) sendJoin(roomId);
        markReady();
        break;
      case "reconnecting":
        // Whatever was in flight on the old socket is gone: a gap replay, or a `left`.
        replaying.clear();
        leaving.clear();
        for (const roomId of [...seqByRoom.keys(), ...pendingJoins.keys()]) {
          if (!wantedRooms.has(roomId)) dropRoom(roomId, leftBeforeJoined(roomId));
        }
        break;
      case "closed": {
        const reason = new Error(closeReason);
        failReady(reason);
        for (const roomId of pendingJoins.keys()) rejectJoins(roomId, reason);
        break;
      }
    }
    for (const handler of statusHandlers) {
      // A handler may call close(). Later handlers have then already been told "closed".
      if (connection.status === status) handler(status);
    }
  }

  function forgetRoom(roomId: string): void {
    seqByRoom.delete(roomId);
    epochByRoom.delete(roomId);
    joinedSeqByRoom.delete(roomId);
    replaying.delete(roomId);
    if (pendingByRoom.delete(roomId)) reportPending(roomId);
  }

  function reportPending(roomId: string): void {
    const items = pendingByRoom.get(roomId) ?? [];
    for (const handler of pendingHandlers) handler({ roomId, items });
  }

  function addPending(envelope: PendingEnvelope<E>): void {
    const { roomId, id, ts, type, data } = envelope;
    const queue = pendingByRoom.get(roomId);
    if (!queue || queue.some((item) => item.id === id)) return;
    // `data` was matched to `type` by the decoder, which TypeScript cannot follow here.
    pendingByRoom.set(roomId, [...queue, { id, ts, type, data } as PendingEvent<E>]);
    reportPending(roomId);
  }

  function removePending(roomId: string, id: string): void {
    const queue = pendingByRoom.get(roomId);
    if (!queue?.some((item) => item.id === id)) return;
    pendingByRoom.set(
      roomId,
      queue.filter((item) => item.id !== id),
    );
    reportPending(roomId);
  }

  function moderate(roomId: string, id: string, decision: "approve" | "reject"): void {
    const frame = { v: PROTOCOL_VERSION, kind: "moderate", roomId, id, decision } as const;
    const valid = clientMessageSchema.safeParse(frame);
    if (!valid.success) throw new TypeError(`Invalid ${decision}: ${describeIssues(valid.error)}`);
    sendRaw(frame);
  }

  /** Forget a room this client is no longer in, along with any join still waiting on it. */
  function dropRoom(roomId: string, reason: Error): void {
    forgetRoom(roomId);
    rejectJoins(roomId, reason);
  }

  function rejectJoins(roomId: string, reason: Error): void {
    const waiters = pendingJoins.get(roomId) ?? [];
    pendingJoins.delete(roomId);
    for (const { reject } of waiters) reject(reason);
  }

  function reportError(error: LiveWireError): void {
    for (const handler of errorHandlers) handler(error);
  }

  /** Join from the last position seen in the room, or from now if there is none. */
  function sendJoin(roomId: string): void {
    const sinceSeq = seqByRoom.get(roomId);
    const epoch = epochByRoom.get(roomId);
    sendRaw({
      v: PROTOCOL_VERSION,
      kind: "join",
      roomId,
      ...(sinceSeq === undefined ? {} : { sinceSeq }),
      ...(epoch === undefined ? {} : { epoch }),
    });
  }

  /**
   * True if `seq` does not directly follow `previous`. Rejoins from the last seq seen, once
   * per room: the replay brings the missing events and the one at `seq` again, in order.
   */
  function replayGap(roomId: string, previous: number, seq: number): boolean {
    if (seq <= previous + 1) return false;
    if (!replaying.has(roomId) && connection.isOpen) {
      replaying.add(roomId);
      sendJoin(roomId);
    }
    return true;
  }

  /**
   * Move past the event at `seq`. False if it must not be delivered now: it is a duplicate
   * (for example where a replay overlaps live events), or it would be out of order.
   */
  function advance(roomId: string, seq: number): boolean {
    const previous = seqByRoom.get(roomId);
    if (previous !== undefined && seq <= previous) return false;
    if (previous !== undefined && replayGap(roomId, previous, seq)) return false;
    seqByRoom.set(roomId, seq);
    return true;
  }

  /**
   * True if the app left the room and joined it again, and the server has not come to that yet.
   * What it sends until its `left` belongs to the earlier membership.
   */
  function isStale(roomId: string | undefined): boolean {
    return roomId !== undefined && leaving.has(roomId) && wantedRooms.has(roomId);
  }

  function handleLeft(roomId: string): void {
    const left = leaving.get(roomId) ?? 0;
    if (left > 1) leaving.set(roomId, left - 1);
    else leaving.delete(roomId);
    // If the app has joined again, the room's position is already that of the new join.
    if (left === 0 || !wantedRooms.has(roomId)) forgetRoom(roomId);
  }

  function dispatch(envelope: EventEnvelope<E>): void {
    if (!advance(envelope.roomId, envelope.seq)) return;
    const meta: EventMeta = { roomId: envelope.roomId, seq: envelope.seq, ts: envelope.ts };
    for (const handler of handlers.get(envelope.type) ?? []) handler(envelope.data, meta);
  }

  function handleMessage(data: unknown): void {
    const decoded = decodeServerMessage(events, toText(data));
    if (!decoded.ok) {
      const { code, message, roomId, seq } = decoded.error;
      if (isStale(roomId)) return;
      // An event this client cannot read, for example a type newer than the client, still
      // has a place in the room. Left out, it would look like a gap, and its replay would
      // fail the same way, over and over.
      if (roomId !== undefined && seq !== undefined && !advance(roomId, seq)) return;
      reportError({
        code: "decode_failed",
        reason: code,
        message,
        ...(roomId === undefined ? {} : { roomId }),
      });
      return;
    }
    const message = decoded.value;
    // The connection has already taken note of it, as of every frame.
    if (message.kind === "pong") return;
    if (message.kind !== "left" && isStale(message.roomId)) return;
    switch (message.kind) {
      case "event":
        dispatch(message);
        return;
      case "joined": {
        replaying.delete(message.roomId);
        joinedSeqByRoom.set(message.roomId, message.seq);
        if (!seqByRoom.has(message.roomId)) seqByRoom.set(message.roomId, message.seq);
        // If this is a new epoch, `replay_unavailable` is the next frame and moves the seq too.
        if (message.epoch !== undefined) epochByRoom.set(message.roomId, message.epoch);
        // Every join is a fresh decision about the role, and the server sends the queue again.
        const wasModerator = pendingByRoom.delete(message.roomId);
        if (message.moderator) pendingByRoom.set(message.roomId, []);
        if (message.moderator || wasModerator) reportPending(message.roomId);
        const waiters = pendingJoins.get(message.roomId) ?? [];
        pendingJoins.delete(message.roomId);
        for (const { resolve } of waiters) resolve({ seq: message.seq });
        return;
      }
      case "skipped": {
        const previous = seqByRoom.get(message.roomId);
        if (previous === undefined || message.toSeq <= previous) return;
        // Events missing before the range were lost, not skipped.
        if (replayGap(message.roomId, previous, message.fromSeq)) return;
        seqByRoom.set(message.roomId, message.toSeq);
        return;
      }
      case "pending":
        addPending(message);
        return;
      case "resolved":
        removePending(message.roomId, message.id);
        return;
      case "decided": {
        const { roomId, emitId, decision } = message;
        for (const handler of decisionHandlers) handler({ roomId, emitId, decision });
        return;
      }
      case "left":
        handleLeft(message.roomId);
        return;
      case "error": {
        const joinedSeq = message.roomId ? joinedSeqByRoom.get(message.roomId) : undefined;
        if (message.code === "replay_unavailable" && message.roomId && joinedSeq !== undefined) {
          // Skip what cannot be replayed: live delivery resumes after the joined seq, and
          // the app resyncs everything up to it from a snapshot.
          seqByRoom.set(message.roomId, joinedSeq);
          const resync = { roomId: message.roomId, seq: joinedSeq };
          for (const handler of resyncHandlers) handler(resync);
          return;
        }
        // A refused room would be refused again on every reconnect.
        const refused = message.code === "too_many_rooms" || message.code === "join_forbidden";
        if (refused && message.roomId) {
          wantedRooms.delete(message.roomId);
          dropRoom(message.roomId, new Error(message.message));
        }
        reportError({
          code: message.code,
          message: message.message,
          ...(message.roomId ? { roomId: message.roomId } : {}),
          ...(message.emitId ? { emitId: message.emitId } : {}),
        });
        return;
      }
    }
  }

  function sendRaw(message: RawClientMessage): void {
    connection.send(encode(message));
  }

  return {
    ready,
    get status() {
      return connection.status;
    },
    onStatus(handler) {
      statusHandlers.add(handler);
      return () => {
        statusHandlers.delete(handler);
      };
    },
    join(roomId, joinOptions = {}) {
      return new Promise((resolve, reject) => {
        if (connection.status.state === "closed") {
          reject(new Error(closeReason));
          return;
        }
        // The server could not name the room in its answer to a malformed join, so the promise
        // would never settle.
        const { sinceSeq, epoch } = joinOptions;
        const frame = { v: PROTOCOL_VERSION, kind: "join", roomId, sinceSeq, epoch };
        const valid = clientMessageSchema.safeParse(frame);
        if (!valid.success) {
          reject(new TypeError(`Invalid join: ${describeIssues(valid.error)}`));
          return;
        }
        const waiters = pendingJoins.get(roomId) ?? [];
        waiters.push({ resolve, reject });
        pendingJoins.set(roomId, waiters);
        // Joining right after leaving starts over, instead of resuming where the app was.
        if (leaving.has(roomId) && !wantedRooms.has(roomId)) forgetRoom(roomId);
        wantedRooms.add(roomId);
        if (!seqByRoom.has(roomId) && joinOptions.sinceSeq !== undefined) {
          // Start from the caller's snapshot so the replayed events are delivered.
          seqByRoom.set(roomId, joinOptions.sinceSeq);
          if (joinOptions.epoch !== undefined) epochByRoom.set(roomId, joinOptions.epoch);
        }
        // Offline, the join goes out with the rest of `wantedRooms` when the socket opens.
        if (connection.isOpen) sendJoin(roomId);
      });
    },
    leave(roomId) {
      assertRoomId(roomId);
      wantedRooms.delete(roomId);
      if (connection.isOpen) {
        sendRaw({ v: PROTOCOL_VERSION, kind: "leave", roomId });
        leaving.set(roomId, (leaving.get(roomId) ?? 0) + 1);
        return;
      }
      // The server already dropped this client from the room along with the socket.
      dropRoom(roomId, leftBeforeJoined(roomId));
    },
    emit(roomId, type, data) {
      assertRoomId(roomId);
      const payload = events.parse(type, data);
      if (!payload.ok) throw new TypeError(`Invalid payload for "${type}": ${payload.message}`);
      // Send what the caller passed; the server re-validates and applies transforms once.
      emits += 1;
      const emitId = String(emits);
      sendRaw({ v: PROTOCOL_VERSION, kind: "emit", roomId, type, data, emitId });
      return emitId;
    },
    on(type, handler) {
      let set = handlers.get(type);
      if (!set) {
        set = new Set();
        handlers.set(type, set);
      }
      const wrapped = handler as (data: unknown, meta: EventMeta) => void;
      set.add(wrapped);
      return () => {
        set.delete(wrapped);
      };
    },
    onError(handler) {
      errorHandlers.add(handler);
      return () => {
        errorHandlers.delete(handler);
      };
    },
    onDecision(handler) {
      decisionHandlers.add(handler);
      return () => {
        decisionHandlers.delete(handler);
      };
    },
    onResync(handler) {
      resyncHandlers.add(handler);
      return () => {
        resyncHandlers.delete(handler);
      };
    },
    isModerator(roomId) {
      return pendingByRoom.has(roomId);
    },
    pending(roomId) {
      return pendingByRoom.get(roomId);
    },
    onPending(handler) {
      pendingHandlers.add(handler);
      return () => {
        pendingHandlers.delete(handler);
      };
    },
    approve(roomId, id) {
      moderate(roomId, id, "approve");
    },
    reject(roomId, id) {
      moderate(roomId, id, "reject");
    },
    lastSeq(roomId) {
      return seqByRoom.get(roomId) ?? 0;
    },
    epoch(roomId) {
      return epochByRoom.get(roomId);
    },
    close() {
      connection.close();
    },
  };
}
