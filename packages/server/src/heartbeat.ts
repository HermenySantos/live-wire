/** The part of a `ws` socket the heartbeat uses. */
export interface HeartbeatSocket {
  readonly readyState: number;
  readonly OPEN: number;
  /** True while the server has stopped reading, and so could not hear an answer. */
  readonly isPaused: boolean;
  ping(): void;
  on(event: "ping" | "pong" | "message", listener: () => void): unknown;
}

/**
 * Finds a connection that is gone although nobody closed it, such as a phone that lost its
 * signal. Every `everyMs` it sends a WebSocket ping, which browsers answer by themselves. If
 * nothing at all arrives between two of them, it calls `onDead`. That is `everyMs` to twice
 * `everyMs` after the last sign of life.
 */
export class Heartbeat {
  readonly #socket: HeartbeatSocket;
  readonly #onDead: () => void;
  readonly #timer: NodeJS.Timeout;
  #heard = true;

  constructor(socket: HeartbeatSocket, everyMs: number, onDead: () => void) {
    this.#socket = socket;
    this.#onDead = onDead;
    const heard = () => {
      this.#heard = true;
    };
    socket.on("message", heard);
    socket.on("ping", heard);
    socket.on("pong", heard);
    // One timer per connection, so the pings are spread out like the arrivals were.
    this.#timer = setInterval(() => this.#check(), everyMs);
  }

  stop(): void {
    clearInterval(this.#timer);
  }

  #check(): void {
    if (this.#beat()) return;
    // If this process was busy or suspended, answers may have arrived that it has not read yet.
    // Node reads sockets between timers and immediates, so without this wait a long stall would
    // end with every connection being dropped.
    setImmediate(() => {
      if (!this.#beat()) this.#onDead();
    });
  }

  /** Start the next round. False if nothing was heard in this one. */
  #beat(): boolean {
    // A socket that is closing already has a time limit from `ws`.
    if (this.#socket.readyState !== this.#socket.OPEN) return true;
    if (!this.#heard && !this.#socket.isPaused) return false;
    this.#heard = false;
    this.#socket.ping();
    return true;
  }
}
