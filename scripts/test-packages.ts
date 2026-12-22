/**
 * Packs every publishable package, installs the tarballs with npm in a project outside this
 * workspace, and type-checks and runs `consumer/app.ts` there. The other tests import the
 * TypeScript sources, so only this one notices a broken build, `exports` or dependency list.
 */
import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod";

const root = fileURLToPath(new URL("..", import.meta.url));
const project = mkdtempSync(join(tmpdir(), "live-wire-consumer-"));

function run(cwd: string, command: string, ...args: string[]): void {
  console.log(`$ ${command} ${args.join(" ")}`);
  execFileSync(command, args, { cwd, stdio: "inherit" });
}

/** Every package that is not private, so a new one cannot be forgotten here. */
function publishable(): string[] {
  return readdirSync(join(root, "packages")).filter((name) => {
    const manifest = readFileSync(join(root, "packages", name, "package.json"), "utf8");
    return !z.object({ private: z.boolean().default(false) }).parse(JSON.parse(manifest)).private;
  });
}

function writeJson(name: string, value: unknown): void {
  writeFileSync(join(project, name), JSON.stringify(value, null, 2));
}

try {
  run(root, "pnpm", "build");
  for (const name of publishable()) {
    run(join(root, "packages", name), "pnpm", "pack", "--pack-destination", project);
  }
  const tarballs = readdirSync(project).filter((name) => name.endsWith(".tgz"));

  writeJson("package.json", { name: "consumer", private: true, type: "module" });
  copyFileSync(join(root, "scripts/consumer/app.ts"), join(project, "app.ts"));
  run(
    project,
    "npm",
    "install",
    "--no-audit",
    "--no-fund",
    ...tarballs.map((name) => `./${name}`),
    "react@19",
    "ws@8",
    "zod@4",
    "typescript@5.9",
    "@types/node@22",
    "@types/react@19",
    "@types/ws@8",
  );

  // The two ways a TypeScript project finds packages: Node's own, and a bundler's.
  const strict = { strict: true, target: "ES2022", types: ["node"], outDir: "out" };
  writeJson("tsconfig.json", {
    compilerOptions: { ...strict, module: "NodeNext" },
    files: ["app.ts"],
  });
  writeJson("tsconfig.bundler.json", {
    compilerOptions: { ...strict, module: "ESNext", moduleResolution: "Bundler", noEmit: true },
    files: ["app.ts"],
  });
  run(project, "npx", "tsc", "-p", "tsconfig.bundler.json");
  run(project, "npx", "tsc", "-p", "tsconfig.json");
  run(project, "node", "out/app.js");
  console.log(`${tarballs.length} packages install, type-check and run.`);
} finally {
  rmSync(project, { recursive: true, force: true });
}
