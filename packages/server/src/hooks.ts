import type { IncomingMessage } from "node:http";
import type { EventData, EventMap, EventName } from "@live-wire/core";

/** A client asking to enter a room. */
export interface JoinAttempt {
  /**
   * The HTTP request that opened the connection, with its cookies, headers and URL. It is the
   * same object for the life of the connection, so it can key a `WeakMap` of signed-in users.
   */
  readonly request: IncomingMessage;
  readonly roomId: string;
}

/** A client asking to send an event. Checking `type` narrows `data`. */
export type EmitAttempt<E extends EventMap> = {
  [K in EventName<E>]: {
    /** See `JoinAttempt.request`. */
    readonly request: IncomingMessage;
    readonly roomId: string;
    readonly type: K;
    /** The payload after validation, as the room will receive it. */
    readonly data: EventData<E, K>;
  };
}[EventName<E>];

/** `true` lets the attempt through. Anything else refuses it. */
export type HookVerdict = boolean | Promise<boolean>;

export type ModerationStep =
  | { readonly action: "submitted" }
  /** `seq` is the place in the room that the event got. */
  | { readonly action: "approved"; readonly decidedBy: IncomingMessage; readonly seq: number }
  | { readonly action: "rejected"; readonly decidedBy: IncomingMessage };

/** One step in the life of a moderated event, for an audit log. */
export type ModerationRecord<E extends EventMap> = ModerationStep &
  {
    [K in EventName<E>]: {
      readonly roomId: string;
      /** The same for every record about one event. Random, so unique across restarts. */
      readonly id: string;
      readonly type: K;
      readonly data: EventData<E, K>;
      /** Server time of this step, in epoch milliseconds. */
      readonly at: number;
      /**
       * The request that opened the sender's connection. See `JoinAttempt.request`. Undefined
       * when the sender is connected to another server and this one took the decision. The
       * `submitted` record with the same `id`, on the sender's server, always has it.
       */
      readonly submittedBy: IncomingMessage | undefined;
    };
  }[EventName<E>];

/**
 * `true` lets the client in as an ordinary member, and `"moderator"` as one who also sees and
 * decides the room's moderation queue. Anything else refuses it.
 */
export type JoinVerdict = boolean | "moderator" | Promise<boolean | "moderator">;

/**
 * Ask a hook, and refuse if it fails: a broken check must not let anyone in. Compare the
 * answer to the exact values that allow, because a JavaScript caller can return anything.
 */
export async function ask<A, V>(
  hook: (attempt: A) => V | Promise<V>,
  attempt: A,
  onHookError: (error: unknown) => void,
): Promise<V | false> {
  try {
    return await hook(attempt);
  } catch (error) {
    onHookError(error);
    return false;
  }
}
