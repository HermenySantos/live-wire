# Contributing

Thanks for taking a look. live-wire is early, so issues describing real-time problems you have
hit are as valuable as code.

## Setup

```sh
corepack enable
pnpm install
pnpm check   # typecheck + lint + test, the same as CI
```

The tests of `packages/redis` need `redis-server` (`brew install redis` or
`apt install redis-server`). They start their own, and are skipped if it is not installed.
The same goes for `packages/nats` and `nats-server` (`brew install nats-server` or a
[release](https://github.com/nats-io/nats-server/releases), 2.11 or later).

## Guidelines

- Open an issue before a large change so we can agree on the approach.
- Every behavior change comes with a test. Integration tests that open real sockets live in
  `packages/server/test`.
- Add what users of the packages will notice to `CHANGELOG.md`.
- Wire protocol changes need an update to `docs/design/0001-architecture.md` (or a new ADR).
- Keep commits focused, and use clear present-tense messages (`server: add replay buffer`).
- Run `pnpm format` before pushing.

By contributing you agree that your contributions are licensed under the MIT license.
