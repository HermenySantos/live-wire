import { fork } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { z } from "zod";

// The server and the simulated clients run in their own processes, so that one cannot slow
// down the other and the server's memory is the server's alone. This is how they are told
// what to do.

interface Method<S extends z.ZodType, R> {
  readonly input: S;
  readonly run: (input: z.output<S>) => R | Promise<R>;
}

export type Methods = Record<string, Method<z.ZodType, unknown>>;

/** Lets TypeScript infer the input of `run` from the schema. */
export function method<S extends z.ZodType, R>(
  input: S,
  run: (input: z.output<S>) => R | Promise<R>,
): Method<S, R> {
  return { input, run };
}

const requestSchema = z.object({ id: z.number(), name: z.string(), input: z.unknown() });
const replySchema = z.object({
  id: z.number(),
  result: z.unknown().optional(),
  error: z.string().optional(),
});

/** Answer calls from the process that started this one. */
export function serve(methods: Methods): void {
  process.on("message", async (raw: unknown) => {
    const { id, name, input } = requestSchema.parse(raw);
    try {
      const target = methods[name];
      if (!target) throw new Error(`Unknown method "${name}"`);
      process.send?.({ id, result: await target.run(target.input.parse(input)) });
    } catch (error) {
      process.send?.({ id, error: error instanceof Error ? error.stack : String(error) });
    }
  });
  // Never outlive the harness, however it ended.
  process.on("disconnect", () => process.exit());
}

export interface Remote<M extends Methods> {
  call<K extends keyof M & string>(
    name: K,
    input: z.input<M[K]["input"]>,
  ): Promise<Awaited<ReturnType<M[K]["run"]>>>;
  stop(): Promise<void>;
}

/** Start a TypeScript file that calls `serve(methods)` in a new process. */
export function start<M extends Methods>(file: URL): Remote<M> {
  // Resolved from here, because `--import tsx` alone would look in the current directory.
  const tsx = pathToFileURL(createRequire(import.meta.url).resolve("tsx")).href;
  const child = fork(fileURLToPath(file), {
    execArgv: ["--import", tsx, "--expose-gc"],
    serialization: "advanced", // keeps a Float64Array of samples binary
  });
  const waiting = new Map<number, { resolve(result: unknown): void; reject(e: Error): void }>();
  let nextId = 0;

  child.on("message", (raw: unknown) => {
    const { id, result, error } = replySchema.parse(raw);
    const call = waiting.get(id);
    waiting.delete(id);
    if (error === undefined) call?.resolve(result);
    else call?.reject(new Error(error));
  });
  const exited = new Promise<void>((resolve) => {
    child.on("exit", (code, signal) => {
      const reason = new Error(`${file.pathname} exited (${signal ?? code})`);
      for (const { reject } of waiting.values()) reject(reason);
      waiting.clear();
      resolve();
    });
  });

  return {
    call(name, input) {
      const id = nextId++;
      return new Promise((resolve, reject) => {
        // The other end is this same code, so the compiler has already checked the result.
        waiting.set(id, { resolve: resolve as (result: unknown) => void, reject });
        child.send({ id, name, input }, (error) => {
          if (error) reject(error);
        });
      });
    },
    stop() {
      if (child.connected) child.disconnect();
      return exited;
    },
  };
}
