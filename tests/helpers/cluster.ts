import type { AddressInfo } from 'node:net';
import { pino } from 'pino';
import { TokenService } from '../../src/auth/token-service.js';
import { RealtimeClient, type RealtimeClientOptions } from '../../src/client/realtime-client.js';
import type { ScalingAdapters } from '../../src/scaling/ports.js';
import { createMemoryAdapters } from '../../src/scaling/memory.js';
import { createHttpServer } from '../../src/server/http.js';
import { RealtimeServer, type RealtimeServerOptions } from '../../src/server/realtime-server.js';

export const tokens = new TokenService('integration-test-secret-at-least-32-chars!', 900);

export interface TestNode {
  id: string;
  realtime: RealtimeServer;
  baseUrl: string;
  wsUrl: string;
  stop: () => Promise<void>;
}

export const startNode = async (
  id: string,
  adapters: ScalingAdapters,
  overrides: Partial<RealtimeServerOptions> = {},
): Promise<TestNode> => {
  const realtime = new RealtimeServer({
    nodeId: id,
    tokens,
    adapters,
    logger: pino({ level: 'silent' }),
    allowedOrigins: '*',
    heartbeatIntervalMs: 5_000,
    maxConnections: 100,
    maxConnectionsPerUser: 5,
    collectDefaultMetrics: false,
    ...overrides,
  });
  const http = createHttpServer(realtime, tokens);
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));
  const { port } = http.address() as AddressInfo;
  let stopped = false;
  return {
    id,
    realtime,
    baseUrl: `http://127.0.0.1:${port}`,
    wsUrl: `ws://127.0.0.1:${port}/ws`,
    stop: async () => {
      if (stopped) return;
      stopped = true;
      await realtime.shutdown(1000);
      http.closeAllConnections();
      await new Promise((resolve) => http.close(resolve));
      await adapters.close();
    },
  };
};

/** N nodes sharing one in-memory "Redis" (broker + stores), like a real cluster. */
export const startMemoryCluster = async (
  n: number,
  overrides: Partial<RealtimeServerOptions> = {},
) => {
  const first = createMemoryAdapters();
  const nodes: TestNode[] = [];
  for (let i = 0; i < n; i++) {
    nodes.push(
      await startNode(`node-${i + 1}`, i === 0 ? first : createMemoryAdapters(first), overrides),
    );
  }
  return nodes;
};

export const createClient = (
  userId: string,
  url: RealtimeClientOptions['url'],
  overrides: Partial<RealtimeClientOptions> = {},
) =>
  new RealtimeClient({
    url,
    getToken: async () => tokens.issue(userId).token,
    backoff: { initialMs: 20, maxMs: 200, factor: 2 },
    heartbeatIntervalMs: 60_000,
    ...overrides,
  });

export const waitFor = async (predicate: () => boolean, timeoutMs = 5000, label = 'condition') => {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 10));
  }
};

/** Records everything a client emits, for assertions. */
export const record = (client: RealtimeClient) => {
  const r = {
    messages: [] as string[],
    states: [] as string[],
    closes: [] as number[],
    joined: [] as { room: string; resumed: boolean; history: number }[],
    welcomes: [] as string[],
    errors: [] as string[],
    presence: [] as string[][],
  };
  client.on('message', (m) => r.messages.push(m.text));
  client.on('state', (s) => r.states.push(s));
  client.on('close', (c) => r.closes.push(c.code));
  client.on('joined', (j) =>
    r.joined.push({ room: j.room, resumed: j.resumed, history: j.history.length }),
  );
  client.on('welcome', (w) => r.welcomes.push(w.nodeId));
  client.on('error', (e) => r.errors.push('code' in e ? e.code : e.message));
  client.on('presence', (p) => r.presence.push(p.members));
  return r;
};

export const connectAndJoin = async (client: RealtimeClient, room: string) => {
  const rec = record(client);
  client.connect();
  client.join(room);
  await waitFor(() => rec.joined.length > 0, 5000, 'joined');
  return rec;
};
