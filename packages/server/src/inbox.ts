/** The part of a `ws` socket the inbox uses. */
export interface InboxSocket {
  pause(): void;
  resume(): void;
}

/** One step of work. Returns a promise only if it has to wait, for example for a hook. */
export type InboxTask = () => void | Promise<void>;

/**
 * Handles what one connection sends strictly one at a time, in the order it arrived. A frame
 * that waits for an async hook holds back the frames after it, on this connection only.
 */
export class Inbox {
  readonly #socket: InboxSocket;
  readonly #waiting: InboxTask[] = [];
  #busy = false;

  constructor(socket: InboxSocket) {
    this.#socket = socket;
  }

  push(task: InboxTask): void {
    this.#waiting.push(task);
    if (!this.#busy) this.#run();
  }

  #run(): void {
    for (let task = this.#waiting.shift(); task; task = this.#waiting.shift()) {
      const pending = task();
      if (!pending) continue;
      this.#busy = true;
      // Stop reading, so a client that keeps sending fills its own buffers and not our memory.
      // Only the frames `ws` has already read still arrive, and they wait in the queue.
      this.#socket.pause();
      void pending.finally(() => {
        this.#busy = false;
        this.#socket.resume();
        this.#run();
      });
      return;
    }
  }
}
