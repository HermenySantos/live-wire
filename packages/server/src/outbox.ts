import {
  CLOSE_SLOW_CONSUMER,
  type DeliveryPolicy,
  encode,
  PROTOCOL_VERSION,
  type RawServerMessage,
} from "@live-wire/core";
import type { ModerationQueue, PendingItem } from "./moderation-queue.ts";
import type { ReplayBuffer } from "./replay-buffer.ts";

/** The part of a `ws` socket the outbox uses. */
export interface OutboxSocket {
  readonly readyState: number;
  readonly OPEN: number;
  /** Bytes accepted by `send` that the operating system has not taken yet. */
  readonly bufferedAmount: number;
  /** `onWritten` runs once the frame has left the buffer, never before `send` returns. */
  send(frame: string, onWritten: () => void): void;
  close(code: number, reason: string): void;
}

/** Running totals across all connections. */
export interface DeliveryCounters {
  dropped: number;
  coalesced: number;
  slowDisconnects: number;
}

export interface OutboxEvent {
  readonly roomId: string;
  readonly seq: number;
  readonly type: string;
  readonly policy: DeliveryPolicy;
  readonly frame: string;
}

/** A replay in progress. Frames are read from the room's buffer as the socket drains. */
interface CatchUp {
  readonly replay: ReplayBuffer;
  sentSeq: number;
}

/** How far a moderator has got in a room's queue. */
interface Feed {
  readonly queue: ModerationQueue;
  sentPosition: number;
}

/** One room's events that were not sent because the connection is slow. */
interface Held {
  readonly fromSeq: number;
  toSeq: number;
  /** The newest `latest-wins` event per type. Everything else in the range is skipped. */
  readonly latest: Map<string, OutboxEvent>;
}

/**
 * Everything the server sends to one connection goes through its outbox, which keeps the
 * amount of memory a slow connection can use bounded. See ADR 0001, "Back-pressure".
 */
export class Outbox {
  readonly #socket: OutboxSocket;
  readonly #highWaterMark: number;
  readonly #lowWaterMark: number;
  readonly #counters: DeliveryCounters;
  readonly #catchUps = new Map<string, CatchUp>();
  readonly #held = new Map<string, Held>();
  readonly #feeds = new Map<string, Feed>();
  /** A feed stopped because the socket was filling up. */
  #feedsWaiting = false;
  /** Set at the high-water mark, cleared at the low one, so a connection does not flap. */
  #slow = false;

  constructor(socket: OutboxSocket, highWaterMark: number, counters: DeliveryCounters) {
    this.#socket = socket;
    this.#highWaterMark = highWaterMark;
    this.#lowWaterMark = highWaterMark / 2;
    this.#counters = counters;
  }

  get slow(): boolean {
    return this.#slow;
  }

  get bufferedBytes(): number {
    return this.#socket.bufferedAmount;
  }

  /**
   * Send a reply such as `joined` or `error`. Replies count as `must-deliver`, so a client
   * that keeps sending requests without reading the answers is disconnected too.
   */
  send(message: RawServerMessage): void {
    if (this.#isFull()) this.#disconnect();
    else this.#write(encode(message));
  }

  /** Send a live event, or apply its delivery policy if the connection is slow. */
  deliver(event: OutboxEvent): void {
    if (!this.#isOpen()) return;

    const catchUp = this.#catchUps.get(event.roomId);
    if (catchUp) {
      // The event is already in the room's buffer, and the replay will reach it in order.
      // If the buffer has moved past the replay, the client cannot catch up from here.
      if (!catchUp.replay.canReplayAfter(catchUp.sentSeq)) this.#disconnect();
      return;
    }

    if (event.policy === "must-deliver") {
      if (this.#isFull()) {
        this.#disconnect();
        return;
      }
      this.#release(event.roomId);
      this.#write(event.frame);
      return;
    }

    if (this.#isFull()) this.#slow = true;
    if (this.#slow) this.#hold(event);
    else this.#write(event.frame);
  }

  /** Send every event after `sinceSeq` from the room's buffer, then continue live. */
  replay(roomId: string, replay: ReplayBuffer, sinceSeq: number): void {
    this.#catchUps.set(roomId, { replay, sentSeq: sinceSeq });
    this.#continueReplays();
  }

  /**
   * Send a moderator everything in the room's queue. Like a replay it only fills the socket
   * to the low-water mark, so a long queue cannot disconnect the moderator who has to clear it.
   */
  followQueue(roomId: string, queue: ModerationQueue): void {
    this.#feeds.set(roomId, { queue, sentPosition: 0 });
    this.continueFeeds();
  }

  /** Send what is new in the queues this connection follows, as far as the socket has room. */
  continueFeeds(): void {
    this.#feedsWaiting = false;
    for (const feed of this.#feeds.values()) {
      for (const { frame, position } of feed.queue.after(feed.sentPosition)) {
        if (!this.#isOpen()) return;
        if (this.#socket.bufferedAmount > this.#lowWaterMark) {
          this.#feedsWaiting = true;
          return;
        }
        this.#write(frame);
        feed.sentPosition = position;
      }
    }
  }

  /** Tell a moderator that an event left the queue, unless it was never sent to them. */
  resolve(roomId: string, item: PendingItem): void {
    const feed = this.#feeds.get(roomId);
    if (!feed || item.position > feed.sentPosition) return;
    this.send({ v: PROTOCOL_VERSION, kind: "resolved", roomId, id: item.id });
  }

  /** Forget a room's unsent events. Call when the connection joins or leaves the room. */
  reset(roomId: string): void {
    this.#catchUps.delete(roomId);
    this.#held.delete(roomId);
    this.#feeds.delete(roomId);
  }

  #isOpen(): boolean {
    return this.#socket.readyState === this.#socket.OPEN;
  }

  #isFull(): boolean {
    return this.#socket.bufferedAmount >= this.#highWaterMark;
  }

  #write(frame: string): void {
    if (this.#isOpen()) this.#socket.send(frame, this.#onWritten);
  }

  readonly #onWritten = (): void => {
    if (!this.#slow && this.#catchUps.size === 0 && !this.#feedsWaiting) return;
    if (!this.#isOpen() || this.#socket.bufferedAmount > this.#lowWaterMark) return;
    this.#slow = false;
    for (const roomId of this.#held.keys()) this.#release(roomId);
    this.#continueReplays();
    this.continueFeeds();
  };

  #hold(event: OutboxEvent): void {
    let held = this.#held.get(event.roomId);
    if (!held) {
      held = { fromSeq: event.seq, toSeq: event.seq, latest: new Map() };
      this.#held.set(event.roomId, held);
    }
    held.toSeq = event.seq;
    if (event.policy === "drop") {
      this.#counters.dropped += 1;
      return;
    }
    // Delete first: a Map keeps a replaced key in its old place, and #release needs seq order.
    if (held.latest.delete(event.type)) this.#counters.coalesced += 1;
    held.latest.set(event.type, event);
  }

  /** Send what was held for a room, in seq order, and name the ranges that were skipped. */
  #release(roomId: string): void {
    const held = this.#held.get(roomId);
    if (!held) return;
    this.#held.delete(roomId);
    let nextSeq = held.fromSeq;
    for (const { seq, frame } of held.latest.values()) {
      this.#writeSkipped(roomId, nextSeq, seq - 1);
      this.#write(frame);
      nextSeq = seq + 1;
    }
    this.#writeSkipped(roomId, nextSeq, held.toSeq);
  }

  #writeSkipped(roomId: string, fromSeq: number, toSeq: number): void {
    if (fromSeq > toSeq) return;
    this.#write(encode({ v: PROTOCOL_VERSION, kind: "skipped", roomId, fromSeq, toSeq }));
  }

  /**
   * Fill the socket up to the low-water mark only. The rest is headroom, so a long replay
   * does not make a healthy connection look slow to the next live event in another room.
   */
  #continueReplays(): void {
    for (const [roomId, catchUp] of this.#catchUps) {
      while (this.#isOpen()) {
        if (this.#socket.bufferedAmount > this.#lowWaterMark) return;
        const frame = catchUp.replay.get(catchUp.sentSeq + 1);
        if (frame === undefined) break;
        this.#write(frame);
        catchUp.sentSeq += 1;
      }
      this.#catchUps.delete(roomId);
    }
  }

  #disconnect(): void {
    if (!this.#isOpen()) return;
    this.#counters.slowDisconnects += 1;
    this.#slow = true;
    this.#catchUps.clear();
    this.#held.clear();
    this.#feeds.clear();
    // A graceful close: the client still gets what is buffered, so each reconnect makes
    // progress. `ws` destroys the socket if that takes longer than 30 seconds.
    this.#socket.close(CLOSE_SLOW_CONSUMER, "slow consumer");
  }
}
