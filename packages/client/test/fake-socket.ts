import type { WebSocketLike } from "../src/index.ts";

/** A hand-driven WebSocket. Tests decide when it opens, receives frames and drops. */
export class FakeSocket implements WebSocketLike {
  static last: FakeSocket | undefined;
  readyState = 0;
  protocol = "live-wire.v1";
  sent: string[] = [];
  readonly listeners = new Map<string, Array<(event: { data: unknown; code: number }) => void>>();

  constructor(readonly url: string) {
    FakeSocket.last = this;
  }
  addEventListener(type: string, listener: (event: { data: unknown; code: number }) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }
  emitLocal(type: string, data: unknown = undefined, code = 1006) {
    for (const listener of this.listeners.get(type) ?? []) listener({ data, code });
  }
  send(data: string) {
    this.sent.push(data);
  }
  close() {
    this.readyState = 3;
  }
  open() {
    this.readyState = 1;
    this.emitLocal("open");
  }
  /** The connection is lost, or an attempt to connect fails. */
  drop() {
    this.readyState = 3;
    this.emitLocal("error");
    this.emitLocal("close");
  }
  receive(frame: unknown) {
    this.emitLocal("message", JSON.stringify(frame));
  }
}
