"use client";

import type {
  ConnectionStatus,
  EventHandler,
  JoinOptions,
  LiveWireClient,
  PendingEvent,
} from "@live-wire/client";
import type { EventMap, EventName } from "@live-wire/core";
import { useCallback, useEffect, useRef, useSyncExternalStore } from "react";
import { holdRoom, JOINING, type RoomStatus, roomStatus } from "./room-store.ts";

const CONNECTING: ConnectionStatus = { state: "connecting" };

/** About one frame. A moderator who joins gets the queue one event at a time. */
const PENDING_RENDER_MS = 16;

/**
 * Be in a room for as long as the component is mounted. Components may share a room: it is
 * joined once, and left when the last of them unmounts.
 *
 * `options` are those of `client.join` and are only read when the room is joined, so changing
 * them later does nothing. With `{ sinceSeq: 0 }` the events the server still has are replayed.
 */
export function useRoom<E extends EventMap>(
  client: LiveWireClient<E>,
  roomId: string,
  options?: JoinOptions,
): RoomStatus {
  const latestOptions = useRef(options);
  // Before the subscription below, because effects run in order and that one joins.
  useEffect(() => {
    latestOptions.current = options;
  });
  const subscribe = useCallback(
    (listener: () => void) => holdRoom(client, roomId, latestOptions.current, listener),
    [client, roomId],
  );
  return useSyncExternalStore(
    subscribe,
    () => roomStatus(client, roomId),
    () => JOINING,
  );
}

/**
 * Call `handler` for every event of one type in a room, while the component is mounted. The
 * handler may be a new function on every render: the latest one is called.
 *
 * It only listens. Join the room with `useRoom`, in this component or one that is mounted in the
 * same render or later, or events that arrive before this component exists are missed.
 */
export function useLiveEvent<E extends EventMap, K extends EventName<E>>(
  client: LiveWireClient<E>,
  roomId: string,
  type: K,
  handler: EventHandler<E, K>,
): void {
  const latestHandler = useRef(handler);
  useEffect(() => {
    latestHandler.current = handler;
  });
  useEffect(
    () =>
      client.on(type, (data, meta) => {
        if (meta.roomId === roomId) latestHandler.current(data, meta);
      }),
    [client, roomId, type],
  );
}

/** The connection's status, for example to show "Reconnecting" or to disable a send button. */
export function useConnectionStatus<E extends EventMap>(
  client: LiveWireClient<E>,
): ConnectionStatus {
  const subscribe = useCallback((listener: () => void) => client.onStatus(listener), [client]);
  return useSyncExternalStore(
    subscribe,
    () => client.status,
    () => CONNECTING,
  );
}

/**
 * A room's moderation queue, oldest first, or undefined if the server did not make this client a
 * moderator of the room. Decide with `client.approve` and `client.reject`.
 */
export function usePending<E extends EventMap>(
  client: LiveWireClient<E>,
  roomId: string,
): readonly PendingEvent<E>[] | undefined {
  const subscribe = useCallback(
    (listener: () => void) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const stop = client.onPending((queue) => {
        if (queue.roomId !== roomId || timer !== undefined) return;
        timer = setTimeout(() => {
          timer = undefined;
          listener();
        }, PENDING_RENDER_MS);
      });
      return () => {
        clearTimeout(timer);
        stop();
      };
    },
    [client, roomId],
  );
  return useSyncExternalStore(
    subscribe,
    () => client.pending(roomId),
    () => undefined,
  );
}
