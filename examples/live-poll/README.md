# live-poll example

A 25-voter poll over live-wire. One schema (`src/schema.ts`) types the server, the
tally and every voter.

```sh
pnpm install
pnpm --filter @live-wire/example-live-poll start   # spins up a server and 25 voters
pnpm --filter @live-wire/example-live-poll server  # just the server, on LIVE_WIRE_PORT or 8787
```
