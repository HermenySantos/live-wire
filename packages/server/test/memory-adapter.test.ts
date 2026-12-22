import { expect, it } from "vitest";
import { MemoryAdapter } from "../src/index.ts";
import { context, describeAdapter, record, say } from "./adapter-contract.ts";

describeAdapter("MemoryAdapter", () => (options) => new MemoryAdapter(options));

it("has told the server about an event before append returns", async () => {
  const adapter = new MemoryAdapter(context);
  const { heard, listener } = record();
  await adapter.open("r", listener);
  void adapter.append("r", say(1));
  expect(heard).toEqual(["1:chat:1"]);
  await adapter.close();
});
