import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  decodeClientMessage,
  defineEvents,
  NO_COMMON_VERSION,
  offeredSubprotocols,
  selectSubprotocol,
} from "../src/index.ts";

describe("version negotiation", () => {
  it("offers every version, newest first, then the fallback", () => {
    expect(offeredSubprotocols([3, 2])).toEqual(["live-wire.v3", "live-wire.v2", "live-wire"]);
  });

  it("picks the server's newest version that both sides speak", () => {
    expect(selectSubprotocol(offeredSubprotocols([2, 1]), [3, 2, 1])).toBe("live-wire.v2");
    expect(selectSubprotocol(offeredSubprotocols([1]), [2, 1])).toBe("live-wire.v1");
  });

  it("answers with the fallback when there is no version in common", () => {
    expect(selectSubprotocol(offeredSubprotocols([2]), [1])).toBe(NO_COMMON_VERSION);
  });

  it("has no answer for a client that did not offer live-wire", () => {
    expect(selectSubprotocol(["graphql-ws"])).toBeUndefined();
  });
});

describe("frames in another version", () => {
  const events = defineEvents({ ping: z.object({}) });

  it("are told apart from malformed frames", () => {
    const decode = (frame: unknown) => decodeClientMessage(events, JSON.stringify(frame));
    // The rest of the frame may look nothing like version 1.
    expect(decode({ v: 2, op: "subscribe" })).toMatchObject({
      ok: false,
      error: { code: "unsupported_version" },
    });
    expect(decode({ kind: "join", roomId: "r" })).toMatchObject({
      ok: false,
      error: { code: "invalid_envelope" },
    });
  });
});
