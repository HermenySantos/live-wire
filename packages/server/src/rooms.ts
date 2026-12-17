/**
 * In-memory room registry for a single process.
 *
 * Each room owns a monotonically increasing sequence counter. The counter is the
 * basis for per-room ordering and, later, reconnect with replay.
 */
export interface Room<C> {
  readonly id: string;
  readonly members: Set<C>;
  /** Last sequence number issued in this room. 0 means nothing has been sent yet. */
  seq: number;
}

export class RoomRegistry<C> {
  readonly #rooms = new Map<string, Room<C>>();

  get(roomId: string): Room<C> | undefined {
    return this.#rooms.get(roomId);
  }

  join(roomId: string, client: C): Room<C> {
    let room = this.#rooms.get(roomId);
    if (!room) {
      room = { id: roomId, members: new Set(), seq: 0 };
      this.#rooms.set(roomId, room);
    }
    room.members.add(client);
    return room;
  }

  /** Returns true if the client was a member. Empty rooms are dropped. */
  leave(roomId: string, client: C): boolean {
    const room = this.#rooms.get(roomId);
    if (!room) return false;
    const removed = room.members.delete(client);
    // TODO(replay, week 1): keep the seq counter and replay buffer alive for a grace
    // period after the room empties, so a reconnecting client does not see seq reset.
    if (room.members.size === 0) this.#rooms.delete(roomId);
    return removed;
  }

  /** Issue the next sequence number for a room. */
  nextSeq(room: Room<C>): number {
    room.seq += 1;
    return room.seq;
  }

  size(roomId: string): number {
    return this.#rooms.get(roomId)?.members.size ?? 0;
  }

  get roomCount(): number {
    return this.#rooms.size;
  }
}
