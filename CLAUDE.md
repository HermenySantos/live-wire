# CLAUDE.md

Conventions for working on live-wire with Claude Code. Read this before changing code.

## What this is

A TypeScript toolkit for real-time live events. One Zod schema (`defineEvents`) types and
validates every WebSocket event on both server and client. See `README.md`, `ROADMAP.md` and
`docs/design/0001-architecture.md` (the source of truth for protocol decisions). Running on
several servers is in `docs/design/0002-redis.md` and `docs/design/0003-nats.md`, and limits and
bans across servers in `docs/design/0004-people-across-servers.md`.

## Layout

- `packages/core`: schema helpers, envelope (`protocol.ts`), codec. No runtime dependencies
  beyond `zod`. Must run in browsers and Node.
- `packages/server`: Node server on `ws`. Rooms, sequencing, fan-out.
- `packages/redis`: adapter that shares rooms between server processes. Its tests need
  `redis-server` on the PATH and are skipped without it, except in CI.
- `packages/nats`: the same with NATS JetStream. Its tests need `nats-server` on the PATH, under the
  same rule.
- `packages/client`: browser-first client. Uses the WHATWG WebSocket API only, never `ws`
  directly (tests inject `ws`).
- `packages/react`: hooks over `client`. All room bookkeeping is in `room-store.ts`. Supports React 18.
- `packages/loadtest`: load-test harness, not published. Results are in `docs/load-test.md`.
- `docs/guide.md`: every feature with code. The README stays short and links to it.
- `docs/scaling.md`: when to use one server, Redis or NATS, with numbers.
- `examples/live-poll`: runnable end-to-end example.
- `examples/live-qa`: React page and server for a moderated Q&A.
- `examples/replay`: a client drops, misses events and rejoins with `sinceSeq`.

Packages export TypeScript sources directly (`exports: ./src/index.ts`), so nothing has to be built
to develop. What goes to npm is built with `tsc` and uses `publishConfig.exports`. See
`docs/releasing.md`. Publishing is a manual step for the maintainer.

## Commands

- `pnpm check`: typecheck, lint, test. Run it before saying a change is done.
- `pnpm test` / `pnpm test:watch`: Vitest.
- `pnpm test:packages`: build and pack the packages, then install and run them in a project outside
  this repository. Run it after changing a `package.json`, `exports` or the build.
- `pnpm format`: Biome format and safe lint fixes.
- `pnpm example:poll`: run the poll example.
- `pnpm example:replay`: run the replay demo.
- `pnpm example:qa`: serve the live Q&A page.
- `pnpm loadtest <test>`: load test a server on this machine. See `packages/loadtest/README.md`.

## Conventions

- TypeScript strict, ESM only, Node 20+. Relative imports include the `.ts` extension.
- No `any`. Prefer `unknown` plus Zod parsing at boundaries. Public types are inferred from
  schemas, never duplicated by hand.
- Every frame crossing the wire is validated. Never trust `JSON.parse` output directly.
- Errors sent over the wire use the `errorCodeSchema` enum. Add a code there rather than
  sending free-form strings.
- Unimplemented roadmap work is marked `// TODO(<feature>, week N): ...` with a clear
  description. Do not write placeholder code that pretends to work.
- Tests: behavior over implementation. Integration tests use real sockets on port 0.
- Docs and comments: plain English, no em dashes.
- Protocol changes update the ADR in the same commit.

## Do not

- Commit secrets or `.env` files. Only `.env.example` is tracked.
- Add runtime dependencies to `core` or `client` without a strong reason noted in the PR.
- Disable lint rules or type checks to make CI pass.
