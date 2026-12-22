import { PROTOCOL_VERSION } from "./protocol.ts";

/** Protocol versions this build speaks, newest first. */
export const SUPPORTED_VERSIONS: readonly number[] = [PROTOCOL_VERSION];

/**
 * The subprotocol a server picks to say "no version in common". Clients offer it last. A
 * browser cannot read why a handshake was refused, so the server accepts the connection with
 * this name and then closes it with `CLOSE_UNSUPPORTED_VERSION`.
 */
export const NO_COMMON_VERSION = "live-wire";

function subprotocol(version: number): string {
  return `live-wire.v${version}`;
}

/** What a client passes as the second argument of `new WebSocket(url, protocols)`. */
export function offeredSubprotocols(versions = SUPPORTED_VERSIONS): string[] {
  return [...versions.map(subprotocol), NO_COMMON_VERSION];
}

/**
 * The server's answer to an offer: its newest version that the client also speaks, or
 * `NO_COMMON_VERSION`. Undefined if the client offered no live-wire subprotocol at all.
 */
export function selectSubprotocol(
  offered: Iterable<string>,
  versions = SUPPORTED_VERSIONS,
): string | undefined {
  const names = new Set(offered);
  return offeredSubprotocols(versions).find((name) => names.has(name));
}
