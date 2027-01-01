import type { IncomingMessage } from "node:http";
import type { ModerationDecision } from "@live-wire/core";
import type { ModerationQueue, PendingItem } from "./moderation-queue.ts";
import type { ReplayBuffer } from "./replay-buffer.ts";

/** An accepted event. Its place in the room is given by the adapter. */
export interface AcceptedEvent {
  readonly type: string;
  /** The payload after validation. */
  readonly data: unknown;
  /** Server time in epoch milliseconds when it was accepted. */
  readonly ts: number;
}

/** What a client emitted, before anyone approved it. */
export interface Submission extends AcceptedEvent {
  /** Random, so that an answer meant for one event can never reach another. */
  readonly id: string;
  /**
   * The request that opened the sender's connection. It exists only in the process that holds
   * that connection, so elsewhere this is undefined.
   */
  readonly submittedBy: IncomingMessage | undefined;
}

/** An event with its place in the room, encoded once for everyone. */
export interface SequencedEvent {
  readonly seq: number;
  readonly type: string;
  readonly frame: string;
}

/** A room as this process knows it. The adapter keeps it up to date, the server only reads. */
export interface RoomView {
  readonly id: string;
  /** Names this run of the `seq` counter. See ADR 0001. */
  readonly epoch: string;
  /** The last seq that this process has seen. 0 means none yet. */
  readonly seq: number;
  readonly replay: ReplayBuffer;
  readonly queue: ModerationQueue;
}

/**
 * What the adapter tells the server about an open room, after it has updated the `RoomView`.
 * Every process with the room open hears the same changes in the same order.
 */
export interface RoomListener {
  /** The next event. Never leaves out a seq, and never repeats one. */
  onEvent(event: SequencedEvent): void;
  /** Something was added to the moderation queue. */
  onPending(): void;
  /**
   * An event left the moderation queue. The decision is undefined if this process only found out
   * that the event is gone. The sender is then not told. An approved event has been through
   * `onEvent` before this.
   */
  onResolved(item: PendingItem, decision: ModerationDecision | undefined): void;
  /**
   * The view was replaced: the room was lost and starts again under a new epoch, or this
   * process fell too far behind to catch up. Members have to resync.
   */
  onReset(): void;
}

/** The server options an adapter needs, with their defaults filled in. */
export interface AdapterContext {
  readonly replayBufferSize: number;
  readonly roomGraceMs: number;
  readonly maxPendingPerRoom: number;
  /** For failures that no call is waiting for, such as a lost connection. */
  readonly onError: (error: unknown) => void;
  /** What another server passed to `Peers.shareUsage`. */
  readonly onUsage: (usage: string) => void;
  /** What another server passed to `Peers.remove`. */
  readonly onRemoval: (removal: Removal) => void;
}

/** Take a person out of a room. The name is what the server option `identify` answers. */
export interface Removal {
  readonly roomId: string;
  readonly person: string;
}

/**
 * Reaches the other servers that share rooms with this one. They hear of it through their
 * `AdapterContext`, and the server that calls does not. See ADR 0004.
 */
export interface Peers {
  /**
   * Tell the others what people emitted here. Called at most ten times per second, more if there
   * are very many people. It is fine if a server that cannot be reached right now never hears it.
   */
  shareUsage(usage: string): Promise<void>;
  /**
   * Tell the others to remove somebody. This must not get lost: a server that cannot be reached
   * right now has to hear it when it is back. Resolves once that is certain.
   */
  remove(removal: Removal): Promise<void>;
}

/**
 * Where a room's order, replay buffer and moderation queue live. The default keeps them in this
 * process. Other adapters share them, so that a room can have members on many servers.
 *
 * A room exists while any process has it open, and for at least `roomGraceMs` after that.
 * A method that rejects means the shared state could not be reached. Whether the change was
 * made is then unknown.
 */
export interface Adapter {
  /** Undefined if no other server can share these rooms. */
  readonly peers: Peers | undefined;
  /** Follow a room, and create it if it does not exist. Not called again before `release`. */
  open(roomId: string, listener: RoomListener): Promise<RoomView>;
  /** Stop following a room. Its last member on this server has left. */
  release(roomId: string): void;
  /** Bring an open room's view up to everything that happened before this call. */
  refresh(roomId: string): Promise<void>;
  /** Give an event the next seq. Resolves with the seq, or 0 if the room does not exist. */
  append(roomId: string, event: AcceptedEvent): Promise<number>;
  /** Put an event in the moderation queue. */
  submit(roomId: string, submission: Submission): Promise<"queued" | "full">;
  /**
   * Take an event out of the queue and append it, as one step. Resolves with its seq, or
   * undefined if it is not in the queue any more. `ts` is the time of the approval.
   */
  approve(roomId: string, item: PendingItem, ts: number): Promise<number | undefined>;
  /** Take an event out of the queue. Resolves with false if it is not there any more. */
  reject(roomId: string, item: PendingItem): Promise<boolean>;
  close(): Promise<void>;
}

/** Called once when the server starts, which waits for it. */
export type AdapterFactory = (context: AdapterContext) => Adapter | Promise<Adapter>;
