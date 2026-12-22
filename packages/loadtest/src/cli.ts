import { availableParallelism, cpus, totalmem } from "node:os";
import { parseArgs } from "node:util";
import type { z } from "zod";
import type { Scenario } from "./scenario.ts";
import { buffers } from "./scenarios/buffers.ts";
import { burst } from "./scenarios/burst.ts";
import { goLive } from "./scenarios/go-live.ts";
import { rejoin } from "./scenarios/rejoin.ts";
import { sequencing } from "./scenarios/sequencing.ts";
import { slowClients } from "./scenarios/slow-clients.ts";

const flagOf = (option: string) => option.replace(/[A-Z]/g, (c) => `-${c.toLowerCase()}`);

async function run<S extends z.ZodObject>(scenario: Scenario<S>, args: string[]): Promise<void> {
  const names = Object.keys(scenario.options.shape);
  const { values } = parseArgs({
    args,
    options: Object.fromEntries(names.map((name) => [flagOf(name), { type: "string" as const }])),
  });
  const given = names.flatMap((name) => {
    const value = values[flagOf(name)];
    return value === undefined ? [] : [[name, value]];
  });
  const options = scenario.options.parse(Object.fromEntries(given));
  console.log(`${scenario.about}\n`);
  console.log(`machine: ${availableParallelism()} cores, ${cpus()[0]?.model.trim()}`);
  console.log(`memory:  ${Math.round(totalmem() / 2 ** 30)} GiB`);
  console.log(`node:    ${process.version} on ${process.platform}`);
  console.log(`options: ${JSON.stringify(options)}\n`);
  const report = await scenario.run(options);
  const width = Math.max(...Object.keys(report).map((name) => name.length));
  for (const [name, value] of Object.entries(report)) {
    console.log(`${name.padEnd(width)}  ${value}`);
  }
}

const [name, ...args] = process.argv.slice(2);
switch (name) {
  case "go-live":
    await run(goLive, args);
    break;
  case "slow-clients":
    await run(slowClients, args);
    break;
  case "burst":
    await run(burst, args);
    break;
  case "rejoin":
    await run(rejoin, args);
    break;
  case "sequencing":
    await run(sequencing, args);
    break;
  case "buffers":
    await run(buffers, args);
    break;
  default:
    console.error(
      "Usage: pnpm loadtest <go-live | slow-clients | burst | rejoin | buffers | sequencing> [options]",
    );
    console.error("The options of each are listed in packages/loadtest/README.md");
    process.exitCode = 1;
}
