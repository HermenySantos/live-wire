/**
 * What things are called in NATS. A room's streams carry its epoch in their name, so a room that
 * starts over can never be mixed up with its earlier run.
 */
export class Names {
  readonly #prefix: string;

  constructor(prefix: string) {
    // `_` separates the parts of a stream name, and `.` those of a subject.
    if (!/^[A-Za-z0-9-]{1,32}$/.test(prefix)) {
      throw new RangeError(`prefix must be 1 to 32 letters, digits or hyphens, got "${prefix}"`);
    }
    this.#prefix = prefix;
  }

  /** The stream that holds the current epoch of every room. */
  get rooms(): string {
    return `${this.#prefix}_rooms`;
  }

  /** Where a room's current epoch is kept. */
  room(roomId: string): string {
    return `${this.#prefix}.room.${encodeRoom(roomId)}`;
  }

  get allRooms(): string {
    return `${this.#prefix}.room.*`;
  }

  /** The stream that holds the latest removals of people from rooms, and the subject of each. */
  get removalStream(): string {
    return `${this.#prefix}_removals`;
  }

  get removals(): string {
    return `${this.#prefix}.removals`;
  }

  /** Where NATS says that it has stored a removal. */
  get removed(): string {
    return `${this.#prefix}.removed`;
  }

  /** Where servers tell each other what people have emitted. Not stored. */
  get usage(): string {
    return `${this.#prefix}.usage`;
  }

  /** A room's events. A message's place in this stream is the event's `seq`. */
  eventStream(roomId: string, epoch: string): string {
    return `${this.#prefix}_events_${encodeRoom(roomId)}_${epoch}`;
  }

  events(roomId: string, epoch: string): string {
    return `${this.#prefix}.events.${encodeRoom(roomId)}.${epoch}`;
  }

  /** A room's moderation queue. It has one subject per event, which holds its last status. */
  queueStream(roomId: string, epoch: string): string {
    return `${this.#prefix}_queue_${encodeRoom(roomId)}_${epoch}`;
  }

  queued(roomId: string, epoch: string, id: string): string {
    return `${this.#prefix}.queue.${encodeRoom(roomId)}.${epoch}.${id}`;
  }

  /** Where NATS publishes what it has stored, with the place it got. */
  changes(roomId: string, epoch: string, log: "events" | "queue"): string {
    return `${this.#prefix}.changes.${encodeRoom(roomId)}.${epoch}.${log}`;
  }

  /** All changes to a room, under any epoch. */
  allChanges(roomId: string): string {
    return `${this.#prefix}.changes.${encodeRoom(roomId)}.>`;
  }

  parseChange(subject: string): { epoch: string; log: string } {
    const [, , , epoch = "", log = ""] = subject.split(".");
    return { epoch, log };
  }

  /** Matches the subjects of every room's streams. */
  get allStreams(): string[] {
    return [`${this.#prefix}.events.>`, `${this.#prefix}.queue.>`];
  }

  /** The room and epoch of a stream, or undefined if it is not one of ours. */
  parseStream(name: string): { roomId: string; epoch: string } | undefined {
    if (!name.startsWith(`${this.#prefix}_`)) return undefined;
    const match = /^(?:events|queue)_(.+)_([^_]+)$/.exec(name.slice(this.#prefix.length + 1));
    const [, room, epoch] = match ?? [];
    return room && epoch ? { roomId: decodeRoom(room), epoch } : undefined;
  }
}

/** Of what a room id may contain, `.` would split a subject and `:` is not allowed in file names. */
const encodeRoom = (roomId: string) => roomId.replaceAll(".", "%").replaceAll(":", "=");
const decodeRoom = (name: string) => name.replaceAll("%", ".").replaceAll("=", ":");
