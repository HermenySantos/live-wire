import type { Adapter, RoomListener, RoomView } from "./adapter.ts";

/** Who is in a room on this server. */
export interface Members<C> {
  readonly members: Set<C>;
  /** The members that may see and decide what is in the moderation queue. */
  readonly moderators: Set<C>;
}

/** A room that has members on this server. */
export interface Room<C> extends Members<C> {
  readonly view: RoomView;
}

interface Slot<C> {
  /** Set once the adapter has opened the room. */
  room: Room<C> | undefined;
  readonly opening: Promise<Room<C>>;
  /** Joins between `open` and `enter` or `giveUp`. They keep a room open without members. */
  joining: number;
}

/**
 * Which connections are in which room on this server. Opens a room with the adapter for its
 * first member and releases it after the last one. Everything else about a room is in its view.
 */
export class RoomRegistry<C> {
  readonly #slots = new Map<string, Slot<C>>();
  readonly #adapter: Adapter;
  readonly #listenerFor: (roomId: string, members: Members<C>) => RoomListener;

  constructor(
    adapter: Adapter,
    listenerFor: (roomId: string, members: Members<C>) => RoomListener,
  ) {
    this.#adapter = adapter;
    this.#listenerFor = listenerFor;
  }

  get(roomId: string): Room<C> | undefined {
    return this.#slots.get(roomId)?.room;
  }

  /**
   * First half of a join. Follow it with `enter` or `giveUp`. The two halves are separate so
   * that a member can be added and sent its first frames with no event in between.
   */
  async open(roomId: string): Promise<Room<C>> {
    let slot = this.#slots.get(roomId);
    if (!slot) {
      slot = { room: undefined, opening: this.#load(roomId), joining: 0 };
      this.#slots.set(roomId, slot);
    }
    slot.joining += 1;
    try {
      slot.room = await slot.opening;
      return slot.room;
    } catch (error) {
      // The next join starts over, unless another one that failed here has already done so.
      if (this.#slots.get(roomId) === slot) this.#slots.delete(roomId);
      throw error;
    }
  }

  /** Entering again sets the role again, so a moderator can be made an ordinary member. */
  enter(roomId: string, client: C, role: "member" | "moderator"): void {
    const slot = this.#slots.get(roomId);
    if (!slot?.room) return;
    slot.joining -= 1;
    slot.room.members.add(client);
    if (role === "moderator") slot.room.moderators.add(client);
    else slot.room.moderators.delete(client);
  }

  /** End a join that got as far as `open` but cannot go on. */
  giveUp(roomId: string): void {
    const slot = this.#slots.get(roomId);
    if (!slot) return;
    slot.joining -= 1;
    this.#releaseIfEmpty(roomId, slot);
  }

  leave(roomId: string, client: C): void {
    const slot = this.#slots.get(roomId);
    if (!slot?.room?.members.delete(client)) return;
    slot.room.moderators.delete(client);
    this.#releaseIfEmpty(roomId, slot);
  }

  size(roomId: string): number {
    return this.get(roomId)?.members.size ?? 0;
  }

  /** Forget every room. Call on shutdown, before closing the adapter. */
  clear(): void {
    this.#slots.clear();
  }

  async #load(roomId: string): Promise<Room<C>> {
    const members = { members: new Set<C>(), moderators: new Set<C>() };
    const view = await this.#adapter.open(roomId, this.#listenerFor(roomId, members));
    return { ...members, view };
  }

  #releaseIfEmpty(roomId: string, slot: Slot<C>): void {
    if (slot.joining > 0 || (slot.room && slot.room.members.size > 0)) return;
    this.#slots.delete(roomId);
    this.#adapter.release(roomId);
  }
}
