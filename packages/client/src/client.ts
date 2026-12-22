import {
  decodeServerMessage,
  type ErrorCode,
  type EventData,
  type EventEnvelope,
  type EventInput,
  type EventMap,
  type EventName,
  type EventRegistry,
  encode,
  PROTOCOL_VERSION,
  type RawClientMessage,
} from "@live-wire/core";

/** The subset of the WHATWG WebSocket API the client relies on. */
export interface WebSocketLike {
  readonly readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open" | "close" | "error", listener: () => void): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
}

export type WebSocketConstructor = new (url: string) => WebSocketLike;

const OPEN = 1;

export interface LiveWireClientOptions<E extends EventMap> {
  readonly url: string;
  /** The same registry the server was created with. */
  readonly events: EventRegistry<E>;
  /** Defaults to `globalThis.WebSocket`. Pass `ws` when running in Node 20. */
  readonly WebSocket?: WebSocketConstructor;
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
  readonly code: ErrorCode | "decode_failed";
  readonly message: string;
  readonly roomId?: string;
}

export interface JoinOptions {
  /**
   * Ask the server to replay every event after this seq, for example the seq of an app
   * snapshot. Only used for a room this client is not already tracking: a tracked room
   * always rejoins from its own `lastSeq`, so a lower value cannot cause duplicates.
   */
  readonly sinceSeq?: number;
}

/** The server could not replay the events a rejoin asked for. */
export interface ResyncNeeded {
  readonly roomId: string;
  /** The room's seq when the join was accepted. Live events continue after it. */
  readonly seq: number;
}

export interface LiveWireClient<E extends EventMap> {
  /** Resolves when the socket is open. */
  readonly ready: Promise<void>;
  /**
   * Join a room. Resolves with the room's current seq once the server confirms.
   * Rejoining a room the client already tracks sends its `lastSeq`, so the server replays
   * whatever was missed. See ADR 0001, "Ordering and replay".
   */
  join(roomId: string, options?: JoinOptions): Promise<{ seq: number }>;
  leave(roomId: string): void;
  /** Validate locally, then send. Throws a TypeError on an invalid payload. */
  emit<K extends EventName<E>>(roomId: string, type: K, data: EventInput<E, K>): void;
  /** Subscribe to one event type. Returns an unsubscribe function. */
  on<K extends EventName<E>>(type: K, handler: EventHandler<E, K>): () => void;
  onError(handler: (error: LiveWireError) => void): () => void;
  /**
   * Called when a rejoin cannot be replayed (`replay_unavailable`). The app should reload
   * the room's state from a snapshot at least as fresh as `seq`. Events after `seq` keep
   * arriving and are delivered as usual. Returns an unsubscribe function.
   */
  onResync(handler: (resync: ResyncNeeded) => void): () => void;
  /** Highest seq seen for a room, or 0. Used for gap detection and replay. */
  lastSeq(roomId: string): number;
  close(): void;
}

function toText(data: unknown): string {
  if (typeof data === "string") return data;
  if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
    return new TextDecoder().decode(data);
  }
  return String(data);
}

export function createLiveWireClient<E extends EventMap>(
  options: LiveWireClientOptions<E>,
): LiveWireClient<E> {
  const { events, url } = options;
  const Ctor =
    options.WebSocket ??
    (globalThis as { WebSocket?: WebSocketConstructor }).WebSocket ??
    undefined;
  if (!Ctor) {
    throw new Error("No WebSocket implementation found. Pass one via options.WebSocket.");
  }

  const handlers = new Map<string, Set<(data: unknown, meta: EventMeta) => void>>();
  const errorHandlers = new Set<(error: LiveWireError) => void>();
  const resyncHandlers = new Set<(resync: ResyncNeeded) => void>();
  const pendingJoins = new Map<string, Array<(result: { seq: number }) => void>>();
  const seqByRoom = new Map<string, number>();
  /** The seq from the latest `joined` per room, so `replay_unavailable` knows where live resumes. */
  const joinedSeqByRoom = new Map<string, number>();
  /** Rooms with a gap-triggered rejoin in flight, so a burst of gaps sends one request. */
  const replaying = new Set<string>();

  // TODO(reconnect, week 3): wrap the socket in a reconnecting transport with jittered
  // exponential backoff, re-join every room on open, and send `sinceSeq` so the
  // server can replay missed events. Today a dropped socket stays dropped.
  const socket = new Ctor(url);

  const ready = new Promise<void>((resolve, reject) => {
    socket.addEventListener("open", () => resolve());
    socket.addEventListener("error", () =>
      reject(new Error(`WebSocket error while connecting to ${url}`)),
    );
  });
  // Avoid an unhandled rejection if the caller never awaits `ready`.
  ready.catch(() => {});

  function reportError(error: LiveWireError): void {
    for (const handler of errorHandlers) handler(error);
  }

  function sendJoin(roomId: string, sinceSeq: number | undefined): void {
    const join = { v: PROTOCOL_VERSION, kind: "join", roomId } as const;
    sendRaw(sinceSeq === undefined ? join : { ...join, sinceSeq });
  }

  function dispatch(envelope: EventEnvelope<E>): void {
    const previous = seqByRoom.get(envelope.roomId);
    // Duplicates (for example where a replay overlaps live events) are dropped.
    if (previous !== undefined && envelope.seq <= previous) return;
    if (previous !== undefined && envelope.seq > previous + 1) {
      // A gap: never deliver out of order. Rejoin from the last seq seen; the replay
      // brings the missing events and this one again, in order.
      if (!replaying.has(envelope.roomId) && socket.readyState === OPEN) {
        replaying.add(envelope.roomId);
        sendJoin(envelope.roomId, previous);
      }
      return;
    }
    seqByRoom.set(envelope.roomId, envelope.seq);

    const meta: EventMeta = { roomId: envelope.roomId, seq: envelope.seq, ts: envelope.ts };
    for (const handler of handlers.get(envelope.type) ?? []) handler(envelope.data, meta);
  }

  socket.addEventListener("message", (event) => {
    const decoded = decodeServerMessage(events, toText(event.data));
    if (!decoded.ok) {
      reportError({ code: "decode_failed", message: decoded.error.message });
      return;
    }
    const message = decoded.value;
    switch (message.kind) {
      case "event":
        dispatch(message);
        return;
      case "joined": {
        replaying.delete(message.roomId);
        joinedSeqByRoom.set(message.roomId, message.seq);
        if (!seqByRoom.has(message.roomId)) seqByRoom.set(message.roomId, message.seq);
        const waiters = pendingJoins.get(message.roomId) ?? [];
        pendingJoins.delete(message.roomId);
        for (const resolve of waiters) resolve({ seq: message.seq });
        return;
      }
      case "left":
        seqByRoom.delete(message.roomId);
        joinedSeqByRoom.delete(message.roomId);
        replaying.delete(message.roomId);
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
        reportError({
          code: message.code,
          message: message.message,
          ...(message.roomId ? { roomId: message.roomId } : {}),
        });
        return;
      }
    }
  });

  function sendRaw(message: RawClientMessage): void {
    if (socket.readyState !== OPEN) {
      throw new Error("live-wire client is not connected. Await client.ready first.");
    }
    socket.send(encode(message));
  }

  return {
    ready,
    async join(roomId, joinOptions = {}) {
      await ready;
      return new Promise((resolve) => {
        const waiters = pendingJoins.get(roomId) ?? [];
        waiters.push(resolve);
        pendingJoins.set(roomId, waiters);
        const tracked = seqByRoom.get(roomId);
        if (tracked === undefined && joinOptions.sinceSeq !== undefined) {
          // Start from the caller's snapshot so the replayed events are delivered.
          seqByRoom.set(roomId, joinOptions.sinceSeq);
        }
        sendJoin(roomId, tracked ?? joinOptions.sinceSeq);
      });
    },
    leave(roomId) {
      sendRaw({ v: PROTOCOL_VERSION, kind: "leave", roomId });
    },
    emit(roomId, type, data) {
      const payload = events.parse(type, data);
      if (!payload.ok) throw new TypeError(`Invalid payload for "${type}": ${payload.message}`);
      // Send what the caller passed; the server re-validates and applies transforms once.
      sendRaw({ v: PROTOCOL_VERSION, kind: "emit", roomId, type, data });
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
    onResync(handler) {
      resyncHandlers.add(handler);
      return () => {
        resyncHandlers.delete(handler);
      };
    },
    lastSeq(roomId) {
      return seqByRoom.get(roomId) ?? 0;
    },
    close() {
      socket.close(1000, "client closed");
    },
  };
}
