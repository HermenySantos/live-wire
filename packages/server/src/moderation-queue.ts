import { encode, PROTOCOL_VERSION } from "@live-wire/core";
import type { Submission } from "./adapter.ts";

export interface PendingItem extends Submission {
  /** Place in the queue. Never sent, only used to know what a moderator already has. */
  readonly position: number;
  /** The encoded `pending` frame, shared by all moderators. */
  readonly frame: string;
}

/** One room's events that wait for a moderator, oldest first. */
export class ModerationQueue {
  readonly #roomId: string;
  readonly #items = new Map<string, PendingItem>();

  constructor(roomId: string) {
    this.#roomId = roomId;
  }

  get size(): number {
    return this.#items.size;
  }

  /** Positions must increase. */
  add(submission: Submission, position: number): void {
    const { id, type, data, ts } = submission;
    const roomId = this.#roomId;
    const frame = encode({ v: PROTOCOL_VERSION, kind: "pending", roomId, id, ts, type, data });
    this.#items.set(id, { ...submission, position, frame });
  }

  get(id: string): PendingItem | undefined {
    return this.#items.get(id);
  }

  /** Remove an event, so that it can be decided only once. Undefined if it is not here. */
  take(id: string): PendingItem | undefined {
    const item = this.#items.get(id);
    this.#items.delete(id);
    return item;
  }

  /** The events that came in after `position` and still wait, oldest first. */
  *after(position: number): Generator<PendingItem> {
    for (const item of this.#items.values()) {
      if (item.position > position) yield item;
    }
  }
}
