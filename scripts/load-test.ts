/**
 * Tiny load generator: N clients in one room, each sends M messages; reports end-to-end
 * delivery latency (send -> received by every other client) percentiles.
 *
 *   BASE_URL=http://localhost:8080 CLIENTS=200 MESSAGES=5 npm run load
 */
import { RealtimeClient } from '../src/client/realtime-client.js';

const BASE_URL = process.env.BASE_URL ?? 'http://localhost:8080';
const CLIENTS = Number(process.env.CLIENTS ?? 100);
const MESSAGES = Number(process.env.MESSAGES ?? 5);
const room = `load-${Date.now()}`;
const wsUrl = `${BASE_URL.replace(/^http/, 'ws')}/ws`;

const token = async (username: string) =>
  (
    (await (
      await fetch(`${BASE_URL}/auth/token`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ username }),
      })
    ).json()) as { token: string }
  ).token;

const latencies: number[] = [];
const started = Date.now();
const clients = await Promise.all(
  Array.from({ length: CLIENTS }, async (_, i) => {
    const t = await token(`load${i}`);
    const c = new RealtimeClient({ url: wsUrl, getToken: async () => t });
    c.on('message', (m) => {
      const sentAt = Number(m.text.split('|')[1]);
      if (m.from !== `load${i}`) latencies.push(Date.now() - sentAt);
    });
    await new Promise<void>((resolve) => {
      c.on('joined', () => resolve());
      c.connect();
      c.join(room);
    });
    return c;
  }),
);
console.log(`${CLIENTS} clients connected and joined in ${Date.now() - started} ms`);

const expected = CLIENTS * MESSAGES * (CLIENTS - 1);
for (let m = 0; m < MESSAGES; m++) {
  await Promise.all(clients.map((c, i) => c.send(room, `msg ${m} from ${i}|${Date.now()}`)));
}
const deadline = Date.now() + 30_000;
while (latencies.length < expected && Date.now() < deadline)
  await new Promise((r) => setTimeout(r, 100));
clients.forEach((c) => c.disconnect());

latencies.sort((a, b) => a - b);
const pct = (p: number) =>
  latencies[Math.min(latencies.length - 1, Math.floor((p / 100) * latencies.length))];
console.log(`Delivered ${latencies.length}/${expected} messages`);
console.log(`Latency ms: p50=${pct(50)} p95=${pct(95)} p99=${pct(99)} max=${latencies.at(-1)}`);
if (latencies.length < expected) {
  console.error(`FAIL: ${expected - latencies.length} messages were not delivered`);
  process.exit(1);
}
