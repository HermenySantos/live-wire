import { randomUUID } from "node:crypto";
import type { IncomingMessage } from "node:http";
import { encode, PROTOCOL_VERSION } from "@live-wire/core";

/** What a client emitted, before anyone approved it. */
export interface Submission {
  readonly type: string;
  /** The payload after validation. */
  readonly data: unknown;
  /** When the server accepted it into the queue. */
  readonly ts: number;
  /** The request that opened the sender's connection. */
  readonly submittedBy: IncomingMessage;
}

export interface PendingItem extends Submission {
  readonly id: string;
  /** Place in the queue. Only used on this server, to know what a moderator already has. */
  readonly position: number;
  /** The encoded `pending` frame, shared by all moderators. */
  readonly frame: string;
}

/** One room's events that wait for a moderator, oldest first. */
export class ModerationQueue {
  readonly #roomId: string;
  readonly #capacity: number;
  readonly #items = new Map<string, PendingItem>();
  #lastPosition = 0;

  constructor(roomId: string, capacity: number) {
    this.#roomId = roomId;
    this.#capacity = capacity;
  }

  /** Undefined if the queue is full. */
  add(submission: Submission): PendingItem | undefined {
    if (this.#items.size >= this.#capacity) return undefined;
    const { type, data, ts } = submission;
    const id = randomUUID();
    this.#lastPosition += 1;
    const item: PendingItem = {
      ...submission,
      id,
      position: this.#lastPosition,
      frame: encode({
        v: PROTOCOL_VERSION,
        kind: "pending",
        roomId: this.#roomId,
        id,
        ts,
        type,
        data,
      }),
    };
    this.#items.set(id, item);
    return item;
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
