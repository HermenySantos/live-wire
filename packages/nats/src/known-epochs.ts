/** What NATS answered about a room. */
export interface FoundRoom {
  readonly epoch: string;
  /** For how long the room's entry is certain to exist, counted from when NATS was asked. */
  readonly lifeMs: number;
}

/**
 * Remembers which epoch a room has, for events that go to rooms which are not open on this server.
 * Without it, every such event would ask NATS first.
 *
 * A room gets a new epoch in two cases only. Its entry has run out, so nothing is remembered for
 * longer than the entry is certain to exist. Or its events were lost, and then its old streams are
 * deleted first: nobody takes an event for the old epoch, and the caller has to `forget` it.
 */
export class KnownEpochs {
  readonly #find: (roomId: string) => Promise<FoundRoom | undefined>;
  readonly #marginMs: number;
  readonly #now: () => number;
  readonly #known = new Map<string, { readonly epoch: string; readonly until: number }>();
  /** The newest question about each room that has no answer yet. */
  readonly #asking = new Map<string, Promise<FoundRoom | undefined>>();

  /** `marginMs` is how long before the end of a room its epoch is no longer trusted. */
  constructor(
    find: (roomId: string) => Promise<FoundRoom | undefined>,
    marginMs: number,
    now: () => number = () => performance.now(),
  ) {
    this.#find = find;
    this.#marginMs = marginMs;
    this.#now = now;
  }

  /** The room's epoch, or undefined if there is no such room. */
  async get(roomId: string): Promise<string | undefined> {
    const known = this.#fresh(roomId);
    if (known) return known;
    const asking = this.#asking.get(roomId);
    if (asking) {
      await asking.catch(() => {});
      // Only what is remembered counts. That there was no room may be from before it was opened.
      const answer = this.#fresh(roomId);
      if (answer) return answer;
    }
    return this.#ask(roomId);
  }

  /** Nobody takes events for this epoch any more. */
  forget(roomId: string, epoch: string): void {
    const known = this.#known.get(roomId);
    if (known && known.epoch !== epoch) return;
    this.#known.delete(roomId);
    // This may have been asked before the epoch changed.
    this.#asking.delete(roomId);
  }

  /** Call when NATS may have lost data. */
  clear(): void {
    this.#known.clear();
    this.#asking.clear();
  }

  /** Free the memory of rooms that nobody asks about any more. */
  prune(): void {
    for (const roomId of this.#known.keys()) {
      if (!this.#fresh(roomId)) this.#known.delete(roomId);
    }
  }

  #fresh(roomId: string): string | undefined {
    const known = this.#known.get(roomId);
    return known && this.#now() < known.until ? known.epoch : undefined;
  }

  async #ask(roomId: string): Promise<string | undefined> {
    const askedAt = this.#now();
    const asking = this.#find(roomId);
    this.#asking.set(roomId, asking);
    try {
      const found = await asking;
      if (found && this.#asking.get(roomId) === asking) {
        const until = askedAt + found.lifeMs - this.#marginMs;
        this.#known.set(roomId, { epoch: found.epoch, until });
      }
      return found?.epoch;
    } finally {
      if (this.#asking.get(roomId) === asking) this.#asking.delete(roomId);
    }
  }
}
