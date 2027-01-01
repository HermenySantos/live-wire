import { randomUUID } from "node:crypto";
import type {
  AcceptedEvent,
  Adapter,
  AdapterContext,
  AdapterFactory,
  Peers,
  PendingItem,
  Removal,
  RoomListener,
  RoomView,
  Submission,
} from "@live-wire/server";
import {
  JetStreamApiError,
  type JetStreamClient,
  type JetStreamManager,
  type JetStreamPublishOptions,
  jetstream,
  jetstreamManager,
  type StoredMsg,
  type StreamConfig,
  type StreamInfo,
} from "@nats-io/jetstream";
import {
  connect,
  headers,
  type Msg,
  type NatsConnection,
  type NodeConnectionOptions,
  RequestError,
  type Subscription,
} from "@nats-io/transport-node";
import { z } from "zod";
import { type FoundRoom, KnownEpochs } from "./known-epochs.ts";
import { forEachLimited } from "./limit.ts";
import {
  type EventChange,
  encodeEvent,
  parseEvent,
  parseQueued,
  type QueueChange,
  type Received,
  removalSchema,
  STATUS,
} from "./messages.ts";
import { Names } from "./names.ts";
import { type Position, RoomMirror, type Snapshot } from "./room-mirror.ts";

export interface NatsAdapterOptions {
  /** For example `nats://localhost:4222`. Name several servers of a cluster to survive one. */
  readonly servers: string | readonly string[];
  /** Credentials, TLS and other settings for the connection, as the NATS client takes them. */
  readonly connection?: Pick<
    NodeConnectionOptions,
    "authenticator" | "name" | "pass" | "tls" | "token" | "user"
  >;
  /**
   * Starts every stream name and subject. Defaults to `live-wire`. Applications that share a NATS
   * account need different ones, or their rooms mix.
   */
  readonly prefix?: string;
  /**
   * Where NATS keeps the rooms. Defaults to `file`, which lets them survive a restart of NATS.
   */
  readonly storage?: "file" | "memory";
  /** On how many servers of a NATS cluster each room is kept. Defaults to 1. Use 3 in a cluster. */
  readonly replicas?: number;
  /**
   * How often this server tells NATS that its rooms are still in use, in ms, and checks that it
   * missed nothing. Defaults to 10 seconds. A room outlives a crashed server by `roomGraceMs`
   * plus up to twice this time.
   */
  readonly renewEveryMs?: number;
}

/** How long a request may take before the caller is told that it failed. */
const REQUEST_TIMEOUT_MS = 5000;
/** A connection whose pings go unanswered is replaced after three of these. */
const PING_EVERY_MS = 5000;
/** Rooms that are renewed or cleaned up at the same time. NATS drops requests above 10,000. */
const MAX_PARALLEL = 100;
/** Look for streams of rooms that have expired once in this many renewals. */
const RENEWALS_PER_SWEEP = 6;
/** An approval whose event has not followed by then is completed by whoever notices. */
const UNPUBLISHED_AFTER_MS = 5000;
/** How long NATS remembers the ids of approved events, so that none is published twice. */
const DUPLICATE_WINDOW_MS = 60 * 60 * 1000;
/** How long a closed queue entry is kept, for servers that are listening. The rest see it gone. */
const CLOSED_TTL = "60s";
/** How much of the stream of removals is kept, for servers that lost their connection for a while. */
const REMOVALS_KEPT = 10_000;
const REMOVALS_KEPT_MS = 24 * 60 * 60 * 1000;
/** Most messages asked for at once. */
const BATCH = 1000;
/** Tries to find a room's current epoch while other servers change it. */
const MAX_TRIES = 10;

const nanos = (ms: number) => ms * 1_000_000;

const STREAM_NOT_FOUND = 10059;
/** What NATS answers if a subject's last message is not the one that the publisher expected. */
const WRONG_LAST_SEQUENCE = [10071, 10164];

const hasCode = (error: unknown, ...codes: number[]) =>
  error instanceof JetStreamApiError && codes.includes(error.code);

const epochSchema = z.uuid();

/**
 * Share rooms between servers through NATS JetStream, 2.11 or later. Give every server the same
 * options. The server starts once it is connected, and keeps trying until then. See ADR 0003 for
 * the design.
 */
export function natsAdapter(options: NatsAdapterOptions): AdapterFactory {
  const { renewEveryMs = 10_000, replicas = 1 } = options;
  if (!Number.isInteger(renewEveryMs) || renewEveryMs < 1) {
    throw new RangeError(`renewEveryMs must be a positive integer, got ${renewEveryMs}`);
  }
  const names = new Names(options.prefix ?? "live-wire");
  return async (context) => {
    const { servers } = options;
    const connection = await connect({
      ...options.connection,
      servers: typeof servers === "string" ? servers : [...servers],
      waitOnFirstConnect: true,
      // Keep trying, whatever the reason. The jitter keeps a fleet of servers from returning
      // in step.
      maxReconnectAttempts: -1,
      ignoreAuthErrorAbort: true,
      reconnectDelayHandler: () => 100 + Math.random() * 900,
      pingInterval: PING_EVERY_MS,
    });
    const storage = { storage: options.storage ?? "file", num_replicas: replicas } as const;
    try {
      checkVersion(connection.info?.version);
      const manager = await jetstreamManager(connection, { timeout: REQUEST_TIMEOUT_MS });
      const adapter = new NatsAdapter(connection, manager, names, storage, renewEveryMs, context);
      await adapter.start();
      return adapter;
    } catch (error) {
      await connection.close();
      throw error;
    }
  };
}

/** Older versions ignore a time to live, and rooms would then never expire. */
function checkVersion(version = "unknown"): void {
  const [major = 0, minor = 0] = version.split(".").map(Number);
  if (major < 2 || (major === 2 && minor < 11)) {
    throw new Error(`live-wire needs NATS 2.11 or later, and this is ${version}`);
  }
}

class NatsAdapter implements Adapter, Peers {
  readonly peers = this;
  /** Tells this server's own messages from those of others. */
  readonly #serverId = randomUUID();
  readonly #connection: NatsConnection;
  readonly #manager: JetStreamManager;
  readonly #jetstream: JetStreamClient;
  readonly #names: Names;
  readonly #storage: Pick<StreamConfig, "storage" | "num_replicas">;
  readonly #renewEveryMs: number;
  readonly #context: AdapterContext;
  /** The rooms that are open on this server. */
  readonly #rooms = new Map<string, { mirror: RoomMirror; subscription: Subscription }>();
  /** The epochs of rooms that are not open here, for events that this server sends to them. */
  readonly #epochs = new KnownEpochs((roomId) => this.#lookUp(roomId), REQUEST_TIMEOUT_MS);
  /** Up to where this server has read which stream of removals. */
  #removalsRead = { created: "", seq: 0 };
  /** Reads of the stream of removals, one after the other. */
  #reading: Promise<void> = Promise.resolve();
  #connected = true;
  #closing = false;
  /** Requests without an answer yet. NATS will not answer them on another connection. */
  readonly #abandon = new Set<(error: Error) => void>();
  #renewal: ReturnType<typeof setInterval> | undefined;
  #renewals = 0;
  #renewing = false;
  /** Set by a reconnect during a renewal, whose first requests may have failed. */
  #renewAgain = false;
  /** Streams that looked abandoned in the last sweep. */
  #suspects = new Set<string>();

  constructor(
    connection: NatsConnection,
    manager: JetStreamManager,
    names: Names,
    storage: Pick<StreamConfig, "storage" | "num_replicas">,
    renewEveryMs: number,
    context: AdapterContext,
  ) {
    this.#connection = connection;
    this.#manager = manager;
    this.#jetstream = jetstream(connection, { timeout: REQUEST_TIMEOUT_MS });
    this.#names = names;
    this.#storage = storage;
    this.#renewEveryMs = renewEveryMs;
    this.#context = context;
  }

  async start(): Promise<void> {
    void this.#watchConnection();
    await this.#createRoomsStream();
    this.#connection.subscribe(this.#names.usage, { callback: this.#onUsage });
    this.#connection.subscribe(this.#names.removed, {
      callback: () => void this.#onRemoval(),
    });
    // Nobody is connected to this server yet, so what was removed before does not concern it.
    const { created = "", state } = (await this.#info(this.#names.removalStream)) ?? {};
    this.#removalsRead = { created, seq: state?.last_seq ?? 0 };
    this.#renewal = setInterval(() => void this.#renewAll(), this.#renewEveryMs);
    this.#renewal.unref();
  }

  async open(roomId: string, listener: RoomListener): Promise<RoomView> {
    const { replayBufferSize } = this.#context;
    const mirror: RoomMirror = new RoomMirror(
      roomId,
      replayBufferSize,
      listener,
      (have) => this.#read(roomId, have),
      this.#report,
    );
    // Subscribing first leaves no moment in which a change is in neither.
    const subscription = this.#connection.subscribe(this.#names.allChanges(roomId), {
      callback: (error, message) => {
        if (error) this.#report(error);
        else this.#onChange(mirror, message);
      },
    });
    this.#rooms.set(roomId, { mirror, subscription });
    try {
      await mirror.sync();
    } catch (error) {
      this.release(roomId);
      throw error;
    }
    return mirror.view;
  }

  /** Without renewals the room expires by itself, unless another server has it open. */
  release(roomId: string): void {
    this.#rooms.get(roomId)?.subscription.unsubscribe();
    this.#rooms.delete(roomId);
  }

  async refresh(roomId: string): Promise<void> {
    await this.#rooms.get(roomId)?.mirror.refresh();
  }

  async append(roomId: string, event: AcceptedEvent): Promise<number> {
    const mirror = this.#rooms.get(roomId)?.mirror;
    const publish = (epoch: string) =>
      this.#publish(this.#names.events(roomId, epoch), encodeEvent(event));
    if (mirror) return this.#inRoom(mirror, publish);
    const epoch = await this.#epochs.get(roomId);
    if (!epoch) return 0;
    try {
      return await publish(epoch);
    } catch (error) {
      if (!isUnheard(error)) throw error;
      this.#epochs.forget(roomId, epoch);
      const current = await this.#epochs.get(roomId);
      if (current && current !== epoch) return publish(current);
      if (!current || !(await this.#lastSeq(roomId, epoch))) return 0;
      throw error;
    }
  }

  async submit(roomId: string, submission: Submission): Promise<"queued" | "full"> {
    const { id } = submission;
    const mirror = this.#open(roomId);
    if (mirror.waitingForDecision >= this.#context.maxPendingPerRoom) return "full";
    const publish = (epoch: string) =>
      this.#publish(this.#names.queued(roomId, epoch, id), encodeEvent(submission), {
        headers: withStatus("pending"),
      });
    mirror.submitting(submission);
    try {
      const rev = await this.#inRoom(mirror, async (epoch) => {
        try {
          return await publish(epoch);
        } catch (error) {
          if (!isUnheard(error)) throw error;
          // The first one in this room. Most rooms never need a queue.
          await this.#createQueue(roomId, epoch);
          return publish(epoch);
        }
      });
      mirror.stored(id, rev);
    } catch (error) {
      mirror.forget(id);
      throw error;
    }
    return "queued";
  }

  async approve(roomId: string, item: PendingItem, ts: number): Promise<number | undefined> {
    const event = { type: item.type, data: item.data, ts };
    const epoch = await this.#decide(roomId, item, encodeEvent(event), {
      headers: withStatus("approved"),
    });
    return epoch ? this.#publishApproved(roomId, epoch, item.id, event) : undefined;
  }

  async reject(roomId: string, item: PendingItem): Promise<boolean> {
    const closed = { headers: withStatus("closed"), ttl: CLOSED_TTL };
    return (await this.#decide(roomId, item, "", closed)) !== undefined;
  }

  async shareUsage(usage: string): Promise<void> {
    // The client would keep it for the next connection, and it would count much too late.
    if (!this.#connected) throw new Error("Not connected to NATS");
    this.#connection.publish(this.#names.usage, `${this.#serverId} ${usage}`);
  }

  async remove(removal: Removal): Promise<void> {
    const body = JSON.stringify({ from: this.#serverId, ...removal });
    const publish = () => this.#publish(this.#names.removals, body);
    try {
      await publish();
    } catch (error) {
      if (!isUnheard(error)) throw error;
      // The first one ever, or NATS came back empty.
      await this.#createRemovals();
      await publish();
    }
  }

  async close(): Promise<void> {
    this.#closing = true;
    clearInterval(this.#renewal);
    this.#rooms.clear();
    // `drain` waits for what was sent, which a lost connection would never answer.
    const drained = this.#connected ? this.#connection.drain() : Promise.reject();
    await drained.catch(() => this.#connection.close());
  }

  /**
   * Replace an event's status in the queue, if nobody has done so before. NATS checks that, so of
   * two moderators only one can win. Resolves with the epoch, or undefined for the other one.
   */
  async #decide(
    roomId: string,
    { id, position }: PendingItem,
    body: string,
    options: Partial<JetStreamPublishOptions>,
  ): Promise<string | undefined> {
    const mirror = this.#open(roomId);
    const { epoch } = mirror.view;
    try {
      await this.#publish(this.#names.queued(roomId, epoch, id), body, {
        ...options,
        expect: { lastSubjectSequence: position },
      });
    } catch (error) {
      if (hasCode(error, ...WRONG_LAST_SEQUENCE)) return undefined;
      if (!isUnheard(error)) throw error;
      await mirror.refresh();
      if (mirror.view.epoch === epoch) throw error;
      return undefined; // the queue was lost with the room
    }
    mirror.decided(id);
    return epoch;
  }

  /**
   * The second half of an approval. If this process does not get to the end of it, another one
   * does it again. NATS then recognizes the id, and answers with the seq that the event has.
   */
  async #publishApproved(
    roomId: string,
    epoch: string,
    id: string,
    event: AcceptedEvent,
  ): Promise<number> {
    const subject = this.#names.events(roomId, epoch);
    const seq = await this.#publish(subject, encodeEvent(event), { msgID: id });
    const closed = { headers: withStatus("closed"), ttl: CLOSED_TTL };
    // The event is out, so the approval worked whatever happens to this.
    this.#publish(this.#names.queued(roomId, epoch, id), "", closed).catch(this.#report);
    return seq;
  }

  /** Do something under the room's epoch, and once more if the room turns out to be a new one. */
  async #inRoom<T>(mirror: RoomMirror, action: (epoch: string) => Promise<T>): Promise<T> {
    const { epoch } = mirror.view;
    try {
      return await action(epoch);
    } catch (error) {
      if (!isUnheard(error)) throw error;
      await mirror.refresh();
      if (mirror.view.epoch === epoch) throw error;
      return action(mirror.view.epoch);
    }
  }

  /** What was still running when the adapter was closed fails, and nobody needs to know. */
  readonly #report = (error: unknown): void => {
    if (!this.#closing) this.#context.onError(error);
  };

  #open(roomId: string): RoomMirror {
    const room = this.#rooms.get(roomId);
    if (!room) throw new Error(`Room "${roomId}" is not open`);
    return room.mirror;
  }

  #onChange(mirror: RoomMirror, message: Msg): void {
    try {
      const { subject, headers } = message;
      const { epoch, log } = this.#names.parseChange(subject);
      const rev = Number(headers?.get("Nats-Sequence"));
      const received: Received = { subject, headers, rev, json: () => message.json() };
      mirror.receive(epoch, log === "events" ? parseEvent(received) : parseQueued(received));
    } catch (error) {
      this.#report(error);
    }
  }

  readonly #onUsage = (error: Error | null, message: Msg): void => {
    try {
      if (error) throw error;
      const text = message.string();
      const space = text.indexOf(" ");
      if (text.slice(0, space) !== this.#serverId) this.#context.onUsage(text.slice(space + 1));
    } catch (error) {
      this.#report(error);
    }
  };

  #onRemoval(): Promise<void> {
    this.#reading = this.#reading.then(() => this.#readRemovals()).catch(this.#report);
    return this.#reading;
  }

  /** Read on from the last one. A message that says so may get lost, but not what it is about. */
  async #readRemovals(): Promise<void> {
    const info = await this.#info(this.#names.removalStream);
    if (!info) return;
    const { created, state } = info;
    // Another stream than before: NATS lost the old one, and everything in this one is new. If it
    // only went back to an old copy, what the copy holds has been read.
    if (created !== this.#removalsRead.created) this.#removalsRead = { created, seq: 0 };
    const seq = Math.min(this.#removalsRead.seq, state.last_seq);
    this.#removalsRead = { created, seq };
    if (state.messages === 0) return;
    const first = Math.max(seq + 1, state.first_seq);
    await this.#readStream(this.#names.removalStream, first, state.last_seq, ({ rev, json }) => {
      this.#removalsRead = { created, seq: rev };
      try {
        const { from, ...removal } = removalSchema.parse(json());
        if (from !== this.#serverId) this.#context.onRemoval(removal);
      } catch (error) {
        this.#report(error);
      }
    });
  }

  /** Create the room if needed, keep it alive, and read what the mirror lacks. */
  async #read(roomId: string, have: Position): Promise<Snapshot> {
    const epoch = await this.#keepRoom(roomId, have);
    const known = epoch === have.epoch ? have : { epoch, seq: 0, queueRev: 0 };
    // In this order, the event of an approval that is closed in the queue is always included.
    const { queueRev, queue } = await this.#readQueue(roomId, known);
    const stream = this.#names.eventStream(roomId, epoch);
    const seq = await this.#lastSeq(roomId, epoch);
    if (seq === undefined) throw new Error(`Room "${roomId}" was lost while it was read`);
    const events: EventChange[] = [];
    await this.#readStream(stream, known.seq + 1, seq, (message) => {
      const change = parseEvent(message);
      // If some were deleted while reading, only the unbroken run up to the end is of use.
      if (change.rev !== (events.at(-1)?.rev ?? change.rev - 1) + 1) events.length = 0;
      events.push(change);
    });
    return { epoch, seq, events, queueRev, queue };
  }

  async #readQueue(roomId: string, { epoch, queueRev }: Position) {
    const stream = this.#names.queueStream(roomId, epoch);
    const last = await this.#lastRev(stream);
    // Without a queue stream, nothing was ever submitted.
    if (!last || last === queueRev) return { queueRev: last ?? 0, queue: undefined };
    const queue: QueueChange[] = [];
    // From the start: a status that was replaced or has expired cannot be read any more, so what
    // changed only shows by comparison.
    await this.#readStream(stream, 1, last, (message) => queue.push(parseQueued(message)));
    return { queueRev: last, queue };
  }

  /**
   * Find the room's epoch and renew its time to live. Starts a new epoch if the room does not
   * exist, or if NATS lost its events or went back in time.
   */
  async #keepRoom(roomId: string, have: Position): Promise<string> {
    for (let i = 0; i < MAX_TRIES; i++) {
      const found = await this.#findRoom(roomId);
      // The entry may have expired while NATS was away, and the events are still there.
      const current = found?.epoch ?? have.epoch;
      const seq = current ? await this.#lastSeq(roomId, current) : undefined;
      // A mirror that has seen a later seq proves that NATS came back with an old copy. Its next
      // seqs would be ones that clients have already seen, and would drop as duplicates.
      const isUsable = seq !== undefined && (current !== have.epoch || seq >= have.seq);
      if (isUsable) {
        if (await this.#writeRoom(roomId, current, found?.rev)) return current;
        // Somebody was faster. Usually it was another server that renewed the same epoch.
        if ((await this.#findRoom(roomId))?.epoch === current) return current;
        continue;
      }
      // Servers that still use the old streams notice when these are gone.
      if (current) await this.#deleteStreams(roomId, current);
      const epoch = randomUUID();
      // The stream comes first, so that an entry without one always means that it was lost.
      await this.#createEvents(roomId, epoch);
      if (await this.#writeRoom(roomId, epoch, found?.rev)) return epoch;
      await this.#deleteStreams(roomId, epoch);
    }
    throw new Error(`Room "${roomId}" kept changing while it was opened`);
  }

  /** The room's entry, its place in the stream, and when NATS will delete it. */
  async #findRoom(
    roomId: string,
  ): Promise<{ epoch: string; rev: number; endsAt: number } | undefined> {
    const query = { last_by_subj: this.#names.room(roomId) };
    const get = () => this.#ask(() => this.#manager.streams.getMessage(this.#names.rooms, query));
    let message: StoredMsg | null;
    try {
      message = await get();
    } catch (error) {
      if (!hasCode(error, STREAM_NOT_FOUND)) throw error;
      await this.#createRoomsStream(); // NATS came back empty
      message = await get();
    }
    if (!message) return undefined;
    const ttlMs = Number.parseInt(message.header.get("Nats-TTL"), 10) * 1000;
    const endsAt = message.time.getTime() + ttlMs;
    return { epoch: epochSchema.parse(message.string()), rev: message.seq, endsAt };
  }

  /** The room's epoch, and how much longer its entry lives by the clock of NATS. */
  async #lookUp(roomId: string): Promise<FoundRoom | undefined> {
    const [found, now] = await Promise.all([this.#findRoom(roomId), this.#clock()]);
    return found && { epoch: found.epoch, lifeMs: now === undefined ? 0 : found.endsAt - now };
  }

  /** What time it is for NATS, whose clock decides when an entry ends. */
  async #clock(): Promise<number | undefined> {
    const { ts } = (await this.#info(this.#names.rooms)) ?? {};
    return ts === undefined ? undefined : Date.parse(ts);
  }

  /** False if the entry is not the one that was found. */
  async #writeRoom(roomId: string, epoch: string, foundRev = 0): Promise<boolean> {
    // Two renewals may fail before a room with members is in its grace period.
    const ttlMs = this.#context.roomGraceMs + 2 * this.#renewEveryMs;
    try {
      await this.#publish(this.#names.room(roomId), epoch, {
        ttl: `${Math.ceil(ttlMs / 1000)}s`,
        expect: { lastSubjectSequence: foundRev },
      });
      return true;
    } catch (error) {
      if (hasCode(error, ...WRONG_LAST_SEQUENCE)) return false;
      throw error;
    }
  }

  #lastSeq(roomId: string, epoch: string): Promise<number | undefined> {
    return this.#lastRev(this.#names.eventStream(roomId, epoch));
  }

  /**
   * The number of the last message in a stream, or undefined if there is no such stream. The
   * stream's leader answers this. A replica may lag behind and make a healthy room look old.
   */
  async #lastRev(stream: string): Promise<number | undefined> {
    return (await this.#info(stream))?.state.last_seq;
  }

  async #info(stream: string): Promise<StreamInfo | undefined> {
    try {
      return await this.#ask(() => this.#manager.streams.info(stream));
    } catch (error) {
      if (hasCode(error, STREAM_NOT_FOUND)) return undefined;
      throw error;
    }
  }

  /** Read what is stored from `first` to `last`. */
  async #readStream(
    stream: string,
    first: number,
    last: number,
    onMessage: (message: Received) => void,
  ): Promise<void> {
    for (let next = first; next <= last; ) {
      const start = next;
      await this.#ask(async () => {
        const batch = Math.min(BATCH, last - start + 1);
        const messages = await this.#manager.direct.getBatch(stream, { seq: start, batch });
        for await (const message of messages) {
          next = message.seq + 1;
          const { subject, header, seq } = message;
          if (seq > last) continue;
          onMessage({ subject, headers: header, rev: seq, json: () => message.json() });
        }
      });
      // Any replica may answer a read, and this one lags behind. The next sync tries again.
      if (next === start) throw new Error(`NATS did not return message ${start} of ${stream}`);
    }
  }

  async #createRoomsStream(): Promise<void> {
    await this.#createStream({
      name: this.#names.rooms,
      subjects: [this.#names.allRooms],
      max_msgs_per_subject: 1,
      allow_msg_ttl: true,
    });
  }

  async #createRemovals(): Promise<void> {
    await this.#createStream({
      name: this.#names.removalStream,
      subjects: [this.#names.removals],
      max_msgs: REMOVALS_KEPT,
      max_age: nanos(REMOVALS_KEPT_MS),
      republish: { src: this.#names.removals, dest: this.#names.removed },
    });
  }

  async #createEvents(roomId: string, epoch: string): Promise<void> {
    const subject = this.#names.events(roomId, epoch);
    await this.#createStream({
      name: this.#names.eventStream(roomId, epoch),
      subjects: [subject],
      max_msgs: this.#context.replayBufferSize,
      duplicate_window: nanos(DUPLICATE_WINDOW_MS),
      republish: { src: subject, dest: this.#names.changes(roomId, epoch, "events") },
    });
  }

  async #createQueue(roomId: string, epoch: string): Promise<void> {
    const subjects = this.#names.queued(roomId, epoch, "*");
    const changes = this.#names.changes(roomId, epoch, "queue");
    await this.#createStream({
      name: this.#names.queueStream(roomId, epoch),
      subjects: [subjects],
      max_msgs_per_subject: 1,
      allow_msg_ttl: true,
      republish: { src: subjects, dest: `${changes}.{{wildcard(1)}}` },
    });
  }

  /** Does nothing if the same stream exists. */
  async #createStream(config: Partial<StreamConfig> & { name: string }): Promise<void> {
    await this.#ask(() =>
      this.#manager.streams.add({ ...this.#storage, allow_direct: true, ...config }),
    );
  }

  async #deleteStreams(roomId: string, epoch: string): Promise<void> {
    await this.#deleteStream(this.#names.eventStream(roomId, epoch));
    await this.#deleteStream(this.#names.queueStream(roomId, epoch));
  }

  async #deleteStream(name: string): Promise<void> {
    try {
      await this.#ask(() => this.#manager.streams.delete(name));
    } catch (error) {
      if (!hasCode(error, STREAM_NOT_FOUND)) throw error;
    }
  }

  /** Resolves with the message's place in its stream. */
  async #publish(
    subject: string,
    body: string,
    options: Partial<JetStreamPublishOptions> = {},
  ): Promise<number> {
    return (await this.#ask(() => this.#jetstream.publish(subject, body, options))).seq;
  }

  /**
   * Wait for NATS, but not on a lost connection. The client would keep what is sent now for the
   * next one, and a vote would be counted long after its sender gave up on it.
   */
  async #ask<T>(request: () => Promise<T>): Promise<T> {
    if (!this.#connected) throw new Error("Not connected to NATS");
    let abandon = (_error: Error) => {};
    const lost = new Promise<never>((_, reject) => {
      abandon = reject;
    });
    this.#abandon.add(abandon);
    try {
      return await Promise.race([request(), lost]);
    } finally {
      this.#abandon.delete(abandon);
    }
  }

  async #watchConnection(): Promise<void> {
    for await (const status of this.#connection.status()) {
      if (status.type === "disconnect") {
        this.#connected = false;
        this.#epochs.clear();
        const error = new Error("Lost the connection to NATS");
        for (const abandon of this.#abandon) abandon(error);
        this.#report(error);
      } else if (status.type === "reconnect") {
        this.#connected = true;
        // Changes were missed while the connection was down, and NATS may have lost data.
        this.#renewAgain = this.#renewing;
        void this.#renewAll();
      } else if (status.type === "error") this.#report(status.error);
    }
  }

  async #renewAll(): Promise<void> {
    if (!this.#connected || this.#renewing) return;
    this.#renewing = true;
    this.#epochs.prune();
    try {
      await this.#onRemoval();
      const failures = await forEachLimited(MAX_PARALLEL, this.#rooms, async ([roomId, room]) => {
        await room.mirror.sync();
        const { epoch } = room.mirror.view;
        for (const [id, event] of room.mirror.unpublished(UNPUBLISHED_AFTER_MS)) {
          await this.#publishApproved(roomId, epoch, id, event);
        }
      });
      // One is enough: they mostly fail for the same reason, and there may be thousands.
      if (failures.length > 0) this.#report(failures[0]);
      this.#renewals += 1;
      if (this.#renewals % RENEWALS_PER_SWEEP === 0) await this.#sweep();
    } catch (error) {
      this.#report(error);
    } finally {
      this.#renewing = false;
    }
    if (!this.#renewAgain) return;
    this.#renewAgain = false;
    await this.#renewAll();
  }

  /**
   * NATS deletes a room's entry when its time is up, but not its streams. Delete those without an
   * entry, if they already had none in the last sweep: a new room gets its stream first.
   */
  async #sweep(): Promise<void> {
    const suspects = new Set<string>();
    const names: string[] = [];
    for (const subject of this.#names.allStreams) {
      await this.#ask(async () => {
        for await (const name of this.#manager.streams.names(subject)) names.push(name);
      });
    }
    const failures = await forEachLimited(MAX_PARALLEL, names, async (name) => {
      const stream = this.#names.parseStream(name);
      if (!stream || this.#rooms.get(stream.roomId)?.mirror.view.epoch === stream.epoch) return;
      if ((await this.#findRoom(stream.roomId))?.epoch === stream.epoch) return;
      if (this.#suspects.has(name)) await this.#deleteStream(name);
      else suspects.add(name);
    });
    this.#suspects = suspects;
    if (failures.length > 0) this.#report(failures[0]);
  }
}

/** Nobody took the message. Its stream is gone, was never there, or has no leader right now. */
const isUnheard = (error: unknown) =>
  error instanceof Error && error.cause instanceof RequestError && error.cause.isNoResponders();

function withStatus(status: QueueChange["status"]) {
  const result = headers();
  result.set(STATUS, status);
  return result;
}
