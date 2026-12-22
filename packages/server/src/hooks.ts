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

/** Ask a hook, and refuse if it fails: a broken check must not let anyone in. */
export async function isAllowed<A>(
  hook: (attempt: A) => HookVerdict,
  attempt: A,
  onHookError: (error: unknown) => void,
): Promise<boolean> {
  try {
    // Compared to `true` because a JavaScript caller can return anything.
    return (await hook(attempt)) === true;
  } catch (error) {
    onHookError(error);
    return false;
  }
}
