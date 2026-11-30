import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { compareMessageIds } from '../../src/protocol/types.js';
import { createRedisAdapters } from '../../src/scaling/redis.js';
import {
  connectAndJoin,
  createClient,
  startNode,
  waitFor,
  type TestNode,
} from '../helpers/cluster.js';

/**
 * Same guarantees as the in-memory cluster tests, but through REAL Redis
 * (pub/sub, Streams, sorted sets). Runs in CI; locally set REDIS_URL to enable.
 */
const REDIS_URL = process.env.REDIS_URL;

describe.runIf(REDIS_URL)('cluster over Redis', () => {
  let nodes: TestNode[];
  const room = `redis-room-${Date.now()}`;

  beforeEach(async () => {
    const flush = createRedisAdapters(REDIS_URL!);
    await flush.redis.flushdb();
    await flush.close();
    nodes = await Promise.all([
      startNode('redis-node-1', createRedisAdapters(REDIS_URL!)),
      startNode('redis-node-2', createRedisAdapters(REDIS_URL!)),
      startNode('redis-node-3', createRedisAdapters(REDIS_URL!)),
    ]);
  });
  afterEach(async () => {
    await Promise.all(nodes.map((n) => n.stop()));
  });

  it('fans out across three nodes via Redis pub/sub', async () => {
    const clients = nodes.map((n, i) => createClient(`user${i}`, n.wsUrl));
    const recs = await Promise.all(clients.map((c) => connectAndJoin(c, room)));
    await clients[0]!.send(room, 'to everyone');
    await waitFor(() => recs.every((r) => r.messages.includes('to everyone')), 3000, 'fan-out');
    clients.forEach((c) => c.disconnect());
  });

  it('delivers every message, in id order, when all nodes publish concurrently', async () => {
    // Regression test: separate XADD + PUBLISH let publish order diverge from id order across
    // nodes, and clients dropped "older" ids as already seen. See HistoryStore.appendAndPublish.
    const clients = Array.from({ length: 6 }, (_, i) =>
      createClient(`user${i}`, nodes[i % 3]!.wsUrl),
    );
    const ids: string[][] = clients.map(() => []);
    clients.forEach((c, i) => c.on('message', (m) => ids[i]!.push(m.id)));
    await Promise.all(clients.map((c) => connectAndJoin(c, room)));
    // 15 per client stays inside the per-connection rate-limit burst (20, incl. join + ping).
    await Promise.all(
      clients.flatMap((c, i) => Array.from({ length: 15 }, (_, j) => c.send(room, `${i}-${j}`))),
    );
    await waitFor(
      () => ids.every((l) => l.length === 90),
      10_000,
      'all 90 messages on every client',
    );
    const sorted = [...ids[0]!].sort(compareMessageIds);
    for (const list of ids) expect(list).toEqual(sorted);
    clients.forEach((c) => c.disconnect());
  });

  it('resumes from a Redis Stream after reconnecting to a different node', async () => {
    const alice = createClient('alice', nodes[0]!.wsUrl);
    let target = 1;
    const bob = createClient('bob', () => nodes[target]!.wsUrl, {
      backoff: { initialMs: 300, maxMs: 300, factor: 1 },
      random: () => 0.999,
    });
    await connectAndJoin(alice, room);
    const b = await connectAndJoin(bob, room);

    target = 2;
    bob.simulateNetworkDrop();
    await alice.send(room, 'while away 1');
    await alice.send(room, 'while away 2');

    await waitFor(() => b.joined.length === 2, 3000, 'rejoin');
    expect(b.welcomes).toEqual(['redis-node-2', 'redis-node-3']);
    expect(b.joined[1]).toMatchObject({ resumed: true, history: 2 });
    expect(b.messages).toEqual(['while away 1', 'while away 2']);
    alice.disconnect();
    bob.disconnect();
  });

  it('computes presence across nodes', async () => {
    const a = createClient('alice', nodes[0]!.wsUrl);
    const b = createClient('bob', nodes[2]!.wsUrl);
    const ra = await connectAndJoin(a, room);
    await connectAndJoin(b, room);
    await waitFor(() => ra.presence.some((m) => m.join() === 'alice,bob'), 3000, 'presence');
    a.disconnect();
    b.disconnect();
  });
});
