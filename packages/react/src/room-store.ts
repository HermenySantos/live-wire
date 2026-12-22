import type { JoinOptions, LiveWireClient } from "@live-wire/client";
import type { EventMap } from "@live-wire/core";

/** Where a component's room stands. */
export type RoomStatus =
  /** Not confirmed yet, also while the connection is still being made. */
  | { readonly state: "joining" }
  /** In the room. It stays `joined` while the client reconnects: see `useConnectionStatus`. */
  | { readonly state: "joined" }
  /** The server refused, the room id is not valid, or the client was closed. */
  | { readonly state: "failed"; readonly error: Error };

export const JOINING: RoomStatus = { state: "joining" };
const JOINED: RoomStatus = { state: "joined" };

/** One room of one client, shared by every component that uses it. */
interface Room {
  status: RoomStatus;
  /** One per component. The room is left when the last one goes. */
  readonly listeners: Set<() => void>;
  leave(): void;
}

/** `client.leave` does not count joins, so who still needs a room is kept here. */
const roomsByClient = new WeakMap<object, Map<string, Room>>();

function roomsOf(client: object): Map<string, Room> {
  let rooms = roomsByClient.get(client);
  if (!rooms) {
    rooms = new Map();
    roomsByClient.set(client, rooms);
  }
  return rooms;
}

function enterRoom<E extends EventMap>(
  client: LiveWireClient<E>,
  roomId: string,
  options: JoinOptions | undefined,
): Room {
  const listeners = new Set<() => void>();
  const setStatus = (status: RoomStatus) => {
    room.status = status;
    for (const listener of listeners) listener();
  };
  const fail = (error: Error) => setStatus({ state: "failed", error });
  // A rejoin after a drop can be refused too, long after the first join was accepted.
  const stopListening = client.onError(({ code, roomId: refusedRoom, message }) => {
    if (refusedRoom !== roomId) return;
    if (code === "join_forbidden" || code === "too_many_rooms") fail(new Error(message));
  });
  const room: Room = {
    status: JOINING,
    listeners,
    leave() {
      stopListening();
      // After a failure there is nothing to leave, and an invalid room id would throw.
      if (room.status.state !== "failed") client.leave(roomId);
    },
  };
  client.join(roomId, options).then(() => setStatus(JOINED), fail);
  return room;
}

export function roomStatus(client: object, roomId: string): RoomStatus {
  return roomsByClient.get(client)?.get(roomId)?.status ?? JOINING;
}

/**
 * Join the room if no component has yet, and call `listener` when its status changes. The
 * returned function gives it up, and the last one to do so leaves the room.
 */
export function holdRoom<E extends EventMap>(
  client: LiveWireClient<E>,
  roomId: string,
  options: JoinOptions | undefined,
  listener: () => void,
): () => void {
  const rooms = roomsOf(client);
  const room = rooms.get(roomId) ?? enterRoom(client, roomId, options);
  rooms.set(roomId, room);
  room.listeners.add(listener);
  return () => {
    room.listeners.delete(listener);
    // React unmounts and mounts in one go when a room moves to another component, and always in
    // StrictMode. Waiting for it to finish avoids leaving a room only to join it again.
    queueMicrotask(() => {
      if (room.listeners.size > 0 || rooms.get(roomId) !== room) return;
      rooms.delete(roomId);
      room.leave();
    });
  };
}
