import type { WebSocketConstructor } from "@live-wire/client";
import { WebSocket } from "ws";

/** Nothing listens on port 1, so a connection to it is refused at once. */
const NOWHERE = "ws://127.0.0.1:1";

/**
 * The network between a group of clients and the server, which can be cut or can stall.
 * Clients get `network.WebSocket` and know nothing about it.
 */
export class Network {
  readonly WebSocket: WebSocketConstructor;
  readonly #sockets = new Set<WebSocket>();
  #isCut = false;

  constructor() {
    const isCut = () => this.#isCut;
    const track = (socket: WebSocket) => this.#track(socket);
    this.WebSocket = class extends WebSocket {
      constructor(url: string, protocols: string[]) {
        super(isCut() ? NOWHERE : url, protocols, { perMessageDeflate: false });
        track(this);
      }
    };
  }

  /** Drop every connection and refuse new ones. Both ends notice at once. */
  cut(): void {
    this.#isCut = true;
    for (const socket of this.#sockets) socket.terminate();
  }

  restore(): void {
    this.#isCut = false;
  }

  /** Stop reading, without closing anything: a phone in a tunnel. */
  stall(): void {
    for (const socket of this.#sockets) socket.pause();
  }

  #track(socket: WebSocket): void {
    this.#sockets.add(socket);
    socket.on("close", () => this.#sockets.delete(socket));
  }
}
