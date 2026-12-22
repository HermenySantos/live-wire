import { startQaServer } from "./server.ts";

const { port, hostKey } = await startQaServer(Number(process.env.LIVE_WIRE_PORT ?? 8787));
console.log(`audience: http://localhost:${port}/`);
console.log(`host:     http://localhost:${port}/?host=${hostKey}`);
