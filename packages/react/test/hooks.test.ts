// @vitest-environment happy-dom
import { createLiveWireClient, type LiveWireClient } from "@live-wire/client";
import { defineEvents } from "@live-wire/core";
import { act, cleanup, renderHook } from "@testing-library/react";
import { createElement, StrictMode, useState } from "react";
import { renderToString } from "react-dom/server";
import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { z } from "zod";
import { FakeSocket } from "../../client/test/fake-socket.ts";
import { useConnectionStatus, useLiveEvent, usePending, useRoom } from "../src/index.ts";

const events = defineEvents(
  {
    chat: z.object({ text: z.string() }),
    question: z.object({ text: z.string() }),
  },
  { question: { moderated: true } },
);

let client: LiveWireClient<typeof events.schemas>;
let socket: FakeSocket;

beforeEach(() => {
  client = createLiveWireClient({ url: "ws://test", events, WebSocket: FakeSocket });
  socket = FakeSocket.last as FakeSocket;
  socket.open();
});

afterEach(() => {
  cleanup();
  client.close();
  vi.useRealTimers();
});

const frame = (kind: string, fields: object = {}, roomId = "r") => ({
  v: 1,
  kind,
  roomId,
  ...fields,
});
const joined = (fields: object = {}, roomId = "r") =>
  frame("joined", { seq: 0, epoch: "e", ...fields }, roomId);
const chat = (seq: number, text: string, roomId = "r") =>
  frame("event", { seq, ts: 0, type: "chat", data: { text } }, roomId);
const pending = (id: string) =>
  frame("pending", { id, ts: 0, type: "question", data: { text: id } });
const refused = frame("error", { code: "join_forbidden", message: "Not allowed" });

/** Deliver frames and let React and promises finish. */
const receive = (...frames: object[]) =>
  act(async () => {
    for (const each of frames) socket.receive(each);
  });
/** What was sent, as "join r" or "leave r". */
const sent = () =>
  socket.sent.map((text) => {
    const { kind, roomId } = JSON.parse(text);
    return `${kind} ${roomId}`;
  });

describe("useRoom", () => {
  it("joins, reports the answer and leaves on unmount", async () => {
    const { result, unmount } = renderHook(() => useRoom(client, "r", { sinceSeq: 0 }));
    expect(result.current).toEqual({ state: "joining" });
    expect(JSON.parse(socket.sent[0] ?? "")).toEqual(frame("join", { sinceSeq: 0 }));
    await receive(joined());
    expect(result.current).toEqual({ state: "joined" });
    unmount();
    await act(async () => {});
    expect(sent()).toEqual(["join r", "leave r"]);
  });

  it("joins once in StrictMode", async () => {
    const { result } = renderHook(() => useRoom(client, "r"), { wrapper: StrictMode });
    await receive(joined());
    expect(result.current).toEqual({ state: "joined" });
    expect(sent()).toEqual(["join r"]);
  });

  it("shares a room between components, and leaves with the last one", async () => {
    const first = renderHook(() => useRoom(client, "r"));
    await receive(joined());
    const second = renderHook(() => useRoom(client, "r"));
    expect(second.result.current).toEqual({ state: "joined" });
    first.unmount();
    await act(async () => {});
    expect(sent()).toEqual(["join r"]);
    second.unmount();
    await act(async () => {});
    expect(sent()).toEqual(["join r", "leave r"]);
  });

  it("changes rooms with its argument", async () => {
    const { result, rerender } = renderHook(({ roomId }) => useRoom(client, roomId), {
      initialProps: { roomId: "a" },
    });
    await receive(joined({}, "a"));
    rerender({ roomId: "b" });
    expect(result.current).toEqual({ state: "joining" });
    await receive(joined({}, "b"));
    expect(result.current).toEqual({ state: "joined" });
    expect(sent()).toEqual(["join a", "join b", "leave a"]);
  });

  it("fails when the server refuses, also on a later rejoin", async () => {
    const { result } = renderHook(() => useRoom(client, "r"));
    await receive(joined());
    await receive(refused);
    expect(result.current).toEqual({ state: "failed", error: new Error("Not allowed") });
  });

  it("asks again after a failure once it is mounted again", async () => {
    const first = renderHook(() => useRoom(client, "r"));
    await receive(refused);
    expect(first.result.current.state).toBe("failed");
    first.unmount();
    await act(async () => {});
    const second = renderHook(() => useRoom(client, "r"));
    await receive(joined());
    expect(second.result.current).toEqual({ state: "joined" });
    expect(sent()).toEqual(["join r", "join r"]);
  });

  it("fails on an invalid room id without breaking on unmount", async () => {
    const { result, unmount } = renderHook(() => useRoom(client, "no spaces"));
    await act(async () => {});
    expect(result.current).toMatchObject({ state: "failed", error: expect.any(TypeError) });
    unmount();
    await act(async () => {});
    expect(sent()).toEqual([]);
  });
});

describe("useLiveEvent", () => {
  it("passes typed events of its room, and none after unmount", async () => {
    const texts: string[] = [];
    const { unmount } = renderHook(() => {
      useRoom(client, "r");
      useRoom(client, "other");
      useLiveEvent(client, "r", "chat", (data, meta) => {
        expectTypeOf(data).toEqualTypeOf<{ text: string }>();
        texts.push(`${meta.seq} ${data.text}`);
      });
    });
    await receive(joined(), joined({}, "other"), chat(1, "hi"), chat(1, "not here", "other"));
    unmount();
    await receive(chat(2, "too late"));
    expect(texts).toEqual(["1 hi"]);
  });

  it("calls the handler of the latest render, without subscribing again", async () => {
    const on = vi.spyOn(client, "on");
    const { result } = renderHook(() => {
      const [texts, setTexts] = useState<string[]>([]);
      useRoom(client, "r");
      // Reads state from its own render, which goes wrong if an old handler is kept.
      useLiveEvent(client, "r", "chat", ({ text }) => setTexts([...texts, text]));
      return texts;
    });
    await receive(joined());
    await receive(chat(1, "a"));
    await receive(chat(2, "b"));
    expect(result.current).toEqual(["a", "b"]);
    expect(on).toHaveBeenCalledTimes(1);
  });

  it("refuses unknown events when compiling", () => {
    // @ts-expect-error "nope" is not in the registry.
    const wrong = () => useLiveEvent(client, "r", "nope", () => {});
    expect(wrong).toBeTypeOf("function");
  });
});

describe("useConnectionStatus", () => {
  it("follows the connection", async () => {
    const { result } = renderHook(() => useConnectionStatus(client));
    expect(result.current).toEqual({ state: "open" });
    act(() => socket.drop());
    expect(result.current).toMatchObject({ state: "reconnecting", attempt: 1 });
    act(() => client.close());
    expect(result.current).toEqual({ state: "closed" });
  });
});

describe("usePending", () => {
  it("is the queue for a moderator, also when mounted after it filled, and else undefined", async () => {
    vi.useFakeTimers();
    void client.join("r");
    await receive(joined({ moderator: true }), pending("a"));
    const { result } = renderHook(() => usePending(client, "r"));
    expect(result.current?.map(({ id }) => id)).toEqual(["a"]);
    await receive(joined());
    act(() => vi.advanceTimersByTime(20));
    expect(result.current).toBeUndefined();
  });

  it("renders once for a burst", async () => {
    vi.useFakeTimers();
    let renders = 0;
    void client.join("r");
    await receive(joined({ moderator: true }));
    const { result } = renderHook(() => {
      renders += 1;
      return usePending(client, "r");
    });
    renders = 0;
    await receive(...Array.from({ length: 500 }, (_, i) => pending(`q${i}`)));
    act(() => vi.advanceTimersByTime(20));
    expect(result.current).toHaveLength(500);
    expect(renders).toBe(1);
  });
});

function Page() {
  const room = useRoom(client, "r");
  const connection = useConnectionStatus(client);
  return `${room.state} ${connection.state} ${usePending(client, "r")?.length}`;
}

it("renders on a server as not connected yet, without joining", () => {
  expect(renderToString(createElement(Page))).toBe("joining connecting undefined");
  expect(sent()).toEqual([]);
});
