/**
 * Smoke test against a running deployment (e.g. the docker compose stack behind nginx):
 * connects several clients through the load balancer, checks they are spread over more than
 * one node, and that a message reaches all of them.
 *
 *   BASE_URL=http://localhost:8080 npm run smoke
 */
import { RealtimeClient } from '../src/client/realtime-client.js';

const BASE_URL = process.env.BASE_URL ?? 'http://localhost:8080';
const CLIENTS = Number(process.env.CLIENTS ?? 9);
const room = `smoke-${Date.now()}`;
const wsUrl = `${BASE_URL.replace(/^http/, 'ws')}/ws`;

const getToken = (username: string) => async () => {
  const res = await fetch(`${BASE_URL}/auth/token`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ username }),
  });
  if (!res.ok) throw new Error(`token: HTTP ${res.status}`);
  return ((await res.json()) as { token: string }).token;
};

const clients = Array.from(
  { length: CLIENTS },
  (_, i) => new RealtimeClient({ url: wsUrl, getToken: getToken(`smoke${i}`) }),
);
const nodes: string[] = [];
const received = new Array(CLIENTS).fill(0);

await Promise.all(
  clients.map(
    (c, i) =>
      new Promise<void>((resolve) => {
        c.on('welcome', (w) => nodes.push(w.nodeId));
        c.on('joined', () => resolve());
        c.on('message', () => received[i]++);
        c.connect();
        c.join(room);
      }),
  ),
);

const distribution = nodes.reduce<Record<string, number>>(
  (acc, n) => ({ ...acc, [n]: (acc[n] ?? 0) + 1 }),
  {},
);
console.log('Connections per node:', distribution);

await clients[0]!.send(room, 'smoke test');
const deadline = Date.now() + 5000;
while (received.some((n) => n < 1) && Date.now() < deadline)
  await new Promise((r) => setTimeout(r, 50));
clients.forEach((c) => c.disconnect());

if (received.some((n) => n < 1)) {
  console.error('FAIL: not every client received the message', received);
  process.exit(1);
}
if (Object.keys(distribution).length < 2) {
  console.error('FAIL: all clients landed on one node; load balancing is not working');
  process.exit(1);
}
console.log(
  `OK: ${CLIENTS} clients on ${Object.keys(distribution).length} nodes all received the broadcast`,
);
