import type { Server as HttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import {
  decodeClientMessage,
  type EventData,
  type EventMap,
  type EventName,
  type EventRegistry,
  encode,
  PROTOCOL_VERSION,
  type RawServerMessage,
} from "@live-wire/core";
import { type WebSocket, WebSocketServer } from "ws";
import { RoomRegistry } from "./rooms.ts";

/** What happened on one `join` with `sinceSeq`. Reported through `onRejoin`. */
export interface RejoinReport {
  readonly roomId: string;
  readonly sinceSeq: number;
  /** The room's seq when the join was accepted. */
  readonly roomSeq: number;
  /** Events the client missed: `roomSeq - sinceSeq`. Negative when `sinceSeq` is ahead. */
  readonly missed: number;
  readonly outcome: "replayed" | "unavailable";
  /** Frames sent in the replay. 0 when the client was caught up or replay was unavailable. */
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
  /** Maximum incoming frame size in bytes. Defaults to 64 KiB. */
  readonly maxPayloadBytes?: number;
  /** Maximum rooms a single connection may join. Defaults to 32. */
  readonly maxRoomsPerConnection?: number;
  /** Event frames each room keeps for replay on rejoin. Defaults to 1,000. */
  readonly replayBufferSize?: number;
  /** How long an emptied room keeps its seq and replay buffer, in ms. Defaults to 30 seconds. */
  readonly roomGraceMs?: number;
  /**
   * Called on every `join` that carries `sinceSeq`, after the replay or the error is sent.
   * Use it to log rejoin gaps and size `replayBufferSize` from real numbers. It runs inside
   * the socket's message handler, so keep it cheap and do not throw.
   */
  readonly onRejoin?: (report: RejoinReport) => void;
  /** Clock used for envelope timestamps. Injectable for tests. */
  readonly now?: () => number;
}

export interface LiveWireServer<E extends EventMap> {
  /** The port actually bound (useful with `port: 0`). */
  readonly port: number;
  /** Sequence and broadcast an event from the server side. Returns the assigned seq. */
  broadcast<K extends EventName<E>>(roomId: string, type: K, data: EventData<E, K>): number;
  /** Number of connections currently in a room. */
  roomSize(roomId: string): number;
  close(): Promise<void>;
}

interface Connection {
  readonly socket: WebSocket;
  readonly rooms: Set<string>;
}

function sendFrame(socket: WebSocket, frame: string): void {
  // TODO(back-pressure, week 4): check socket.bufferedAmount against a high-water mark
  // and apply the policy from ADR 0001 (drop, coalesce or disconnect slow consumers).
  if (socket.readyState === socket.OPEN) socket.send(frame);
}

function send(socket: WebSocket, message: RawServerMessage): void {
  sendFrame(socket, encode(message));
}

/**
 * Start a live-wire server. Resolves once it is listening.
 *
 * Scope today: rooms, join and leave, validated emits, per-room sequenced fan-out and
 * replay on rejoin. Back-pressure, moderation and horizontal scaling are tracked in
 * ROADMAP.md.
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
    now = Date.now,
  } = options;

  const rooms = new RoomRegistry<Connection>({ replayBufferSize, graceMs: roomGraceMs });

  const wss = options.server
    ? new WebSocketServer({
        server: options.server,
        maxPayload: maxPayloadBytes,
        ...(options.path ? { path: options.path } : {}),
      })
    : new WebSocketServer({
        port: options.port ?? 0,
        maxPayload: maxPayloadBytes,
        ...(options.host ? { host: options.host } : {}),
        ...(options.path ? { path: options.path } : {}),
      });

  function fanOut(roomId: string, type: string, data: unknown): number {
    const room = rooms.get(roomId);
    if (!room) return 0;
    const seq = rooms.nextSeq(room);
    const frame = encode({
      v: PROTOCOL_VERSION,
      kind: "event",
      roomId,
      seq,
      ts: now(),
      type,
      data,
    });
    room.replay.push(seq, frame);
    for (const member of room.members) {
      if (member.socket.readyState === member.socket.OPEN) member.socket.send(frame);
    }
    return seq;
  }

  wss.on("connection", (socket) => {
    const connection: Connection = { socket, rooms: new Set() };

    socket.on("message", (raw, isBinary) => {
      if (isBinary) {
        send(socket, {
          v: PROTOCOL_VERSION,
          kind: "error",
          code: "invalid_envelope",
          message: "Binary frames are not supported yet",
        });
        return;
      }

      const decoded = decodeClientMessage(events, raw.toString());
      if (!decoded.ok) {
        send(socket, { v: PROTOCOL_VERSION, kind: "error", ...decoded.error });
        return;
      }

      const message = decoded.value;
      switch (message.kind) {
        case "join": {
          if (
            !connection.rooms.has(message.roomId) &&
            connection.rooms.size >= maxRoomsPerConnection
          ) {
            send(socket, {
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "too_many_rooms",
              message: `A connection may join at most ${maxRoomsPerConnection} rooms`,
              roomId: message.roomId,
            });
            return;
          }
          const room = rooms.join(message.roomId, connection);
          connection.rooms.add(message.roomId);
          // ADR 0001: `joined` always comes first, then the replay or `replay_unavailable`.
          // All of it is sent synchronously, so no live event can land in the middle.
          send(socket, { v: PROTOCOL_VERSION, kind: "joined", roomId: room.id, seq: room.seq });
          if (message.sinceSeq === undefined) return;
          const missed = room.replay.since(message.sinceSeq);
          if (missed === undefined) {
            send(socket, {
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "replay_unavailable",
              message: `Events after seq ${message.sinceSeq} cannot be replayed; resync from a snapshot`,
              roomId: room.id,
            });
          } else {
            for (const frame of missed) sendFrame(socket, frame);
          }
          // TODO(load-test, week 8): also report the gap in time (now minus the ts of the
          // last frame the client saw) once the time bound on the buffer is decided.
          options.onRejoin?.({
            roomId: room.id,
            sinceSeq: message.sinceSeq,
            roomSeq: room.seq,
            missed: room.seq - message.sinceSeq,
            outcome: missed === undefined ? "unavailable" : "replayed",
            replayed: missed?.length ?? 0,
            oldestSeq: room.replay.oldestSeq,
          });
          return;
        }
        case "leave": {
          rooms.leave(message.roomId, connection);
          connection.rooms.delete(message.roomId);
          send(socket, { v: PROTOCOL_VERSION, kind: "left", roomId: message.roomId });
          return;
        }
        case "emit": {
          if (!connection.rooms.has(message.roomId)) {
            send(socket, {
              v: PROTOCOL_VERSION,
              kind: "error",
              code: "not_in_room",
              message: "Join a room before emitting to it",
              roomId: message.roomId,
            });
            return;
          }
          // TODO(moderation, week 7): route events marked as moderated into the
          // approve-before-broadcast queue instead of fanning out immediately.
          fanOut(message.roomId, message.type, message.data);
          return;
        }
      }
    });

    socket.on("close", () => {
      for (const roomId of connection.rooms) rooms.leave(roomId, connection);
      connection.rooms.clear();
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
    close() {
      return new Promise<void>((resolve, reject) => {
        rooms.clear();
        for (const client of wss.clients) client.terminate();
        wss.close((error) => (error ? reject(error) : resolve()));
      });
    },
  };
}
