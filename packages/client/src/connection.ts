import { CLOSE_FRAME_TOO_LARGE, NO_COMMON_VERSION, offeredSubprotocols } from "@live-wire/core";
import { type BackoffOptions, backoffDelay } from "./backoff.ts";

/** The subset of the WHATWG WebSocket API the client relies on. */
export interface WebSocketLike {
  readonly readyState: number;
  /** The subprotocol the server picked, once open. It carries the protocol version. */
  readonly protocol: string;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open" | "error", listener: () => void): void;
  addEventListener(type: "close", listener: (event: { code: number }) => void): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
}

export type WebSocketConstructor = new (url: string, protocols: string[]) => WebSocketLike;

const OPEN = 1;

export type ConnectionStatus =
  /** The first attempt to connect is in progress. */
  | { readonly state: "connecting" }
  | { readonly state: "open" }
  /** Waiting for, or making, retry number `attempt`. It starts `delayMs` after this status. */
  | { readonly state: "reconnecting"; readonly attempt: number; readonly delayMs: number }
  /**
   * Final: `close()` was called, the socket dropped with reconnect turned off, or the server
   * does not speak this client's protocol version.
   */
  | { readonly state: "closed" };

export interface ConnectionOptions {
  readonly url: string;
  readonly WebSocket: WebSocketConstructor;
  /** `false` closes the connection for good on the first drop. */
  readonly backoff: BackoffOptions | false;
  /** Silence from the server before asking for a sign of life, and again before giving up. */
  readonly heartbeatMs: number;
  /** The frame that asks. The server answers it, and any frame counts as an answer. */
  readonly ping: string;
  readonly onMessage: (data: unknown) => void;
  readonly onStatus: (status: ConnectionStatus) => void;
  /** The server closed the socket because of a frame over its size limit. */
  readonly onFrameTooLarge: () => void;
  /** The server shares no protocol version with this client. `closed` follows. */
  readonly onUnsupportedVersion: () => void;
}

export interface Connection {
  readonly status: ConnectionStatus;
  readonly isOpen: boolean;
  /** Throws when the socket is not open. Nothing is queued. */
  send(data: string): void;
  close(): void;
}

/**
 * One logical connection over a series of WebSockets. It replaces a dropped socket after a
 * jittered backoff and knows nothing about rooms: the client rejoins them on `open`.
 */
export function openConnection(options: ConnectionOptions): Connection {
  const { url, WebSocket: Ctor, backoff, heartbeatMs, onMessage, onStatus } = options;
  let status: ConnectionStatus = { state: "connecting" };
  let attempt = 0;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let stableTimer: ReturnType<typeof setTimeout> | undefined;
  let silenceTimer: ReturnType<typeof setTimeout> | undefined;
  let socket = connect();

  function setStatus(next: ConnectionStatus): void {
    status = next;
    onStatus(next);
  }

  function connect(): WebSocketLike {
    const opened = new Ctor(url, offeredSubprotocols());
    /** True once this socket was found dead. Whatever it still reports is out of date. */
    let abandoned = false;

    /** Something arrived, so wait for the next silence. */
    function heard(): void {
      clearTimeout(silenceTimer);
      silenceTimer = setTimeout(() => {
        silenceTimer = setTimeout(abandon, heartbeatMs);
        if (opened.readyState === OPEN) opened.send(options.ping);
      }, heartbeatMs);
    }

    function abandon(): void {
      abandoned = true;
      // Its `close` event waits for an answer from the other end, so do not wait for that.
      opened.close();
      handleDrop();
    }

    opened.addEventListener("open", () => {
      if (status.state === "closed") return;
      if (opened.protocol === NO_COMMON_VERSION) {
        // Trying again would get the same answer, from every client in the audience.
        options.onUnsupportedVersion();
        close();
        return;
      }
      if (backoff) {
        // Only a connection that lasts resets the backoff. Resetting on open would let a
        // server that accepts and then drops everyone be hit at the shortest delay forever.
        stableTimer = setTimeout(() => {
          attempt = 0;
        }, backoff.maxDelayMs);
      }
      heard();
      setStatus({ state: "open" });
    });
    opened.addEventListener("message", (event) => {
      if (status.state === "closed" || abandoned) return;
      heard();
      onMessage(event.data);
    });
    // A `close` event always follows `error`, so `close` alone drives reconnecting. The
    // empty listener is needed because `ws` throws on an `error` nobody listens for.
    opened.addEventListener("error", () => {});
    opened.addEventListener("close", ({ code }) => {
      if (!abandoned) handleDrop(code);
    });
    return opened;
  }

  /** `code` is the one the socket closed with, if it did. */
  function handleDrop(code?: number): void {
    if (status.state === "closed") return;
    if (code === CLOSE_FRAME_TOO_LARGE) options.onFrameTooLarge();
    // The app may have called close() while handling that.
    if (isClosed()) return;
    clearTimeout(stableTimer);
    clearTimeout(silenceTimer);
    if (!backoff) {
      setStatus({ state: "closed" });
      return;
    }
    attempt += 1;
    const delayMs = backoffDelay(attempt, backoff);
    // Schedule before notifying, so a status handler can call close() and cancel the retry.
    retryTimer = setTimeout(() => {
      socket = connect();
    }, delayMs);
    setStatus({ state: "reconnecting", attempt, delayMs });
  }

  function close(): void {
    if (status.state === "closed") return;
    clearTimeout(retryTimer);
    clearTimeout(stableTimer);
    clearTimeout(silenceTimer);
    socket.close(1000, "client closed");
    setStatus({ state: "closed" });
  }

  const isClosed = () => status.state === "closed";
  // `status` can lag the socket: it stays "open" while the socket is closing.
  const isOpen = () => status.state === "open" && socket.readyState === OPEN;

  return {
    get status() {
      return status;
    },
    get isOpen() {
      return isOpen();
    },
    send(data) {
      if (!isOpen()) throw new Error("live-wire client is not connected");
      socket.send(data);
    },
    close,
  };
}
