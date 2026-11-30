import { createServer, type AddressInfo } from 'node:net';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { CloseCode } from '../../src/protocol/types.js';
import {
  connectAndJoin,
  createClient,
  startMemoryCluster,
  tokens,
  waitFor,
  type TestNode,
} from '../helpers/cluster.js';
import { rawConnect } from '../helpers/raw-socket.js';

describe('multi-node cluster (shared broker)', () => {
  let nodes: TestNode[];
  const cleanup: (() => void)[] = [];

  beforeEach(async () => {
    nodes = await startMemoryCluster(2);
  });
  afterEach(async () => {
    cleanup.splice(0).forEach((fn) => fn());
    await Promise.all(nodes.map((n) => n.stop()));
  });

  const client = (user: string, url: string | (() => string), overrides = {}) => {
    const c = createClient(user, url, overrides);
    cleanup.push(() => c.disconnect());
    return c;
  };

  it('delivers messages between clients connected to DIFFERENT nodes', async () => {
    const alice = client('alice', nodes[0]!.wsUrl);
    const bob = client('bob', nodes[1]!.wsUrl);
    const a = await connectAndJoin(alice, 'lobby');
    const b = await connectAndJoin(bob, 'lobby');
    expect(a.welcomes).toEqual(['node-1']);
    expect(b.welcomes).toEqual(['node-2']);

    const ack = await alice.send('lobby', 'hello from node-1');
    expect(ack).toMatchObject({ duplicate: false, id: expect.stringMatching(/^\d+-\d+$/) });
    await waitFor(() => b.messages.length === 1, 2000, 'bob receives');
    expect(b.messages).toEqual(['hello from node-1']);
    expect(a.messages).toEqual(['hello from node-1']); // sender gets the canonical copy too
  });

  it('delivers every message to everyone when many clients on different nodes send concurrently', async () => {
    const clients = ['a', 'b', 'c', 'd'].map((u, i) => client(u, nodes[i % 2]!.wsUrl));
    const recs = await Promise.all(clients.map((c) => connectAndJoin(c, 'busy')));
    await Promise.all(
      clients.flatMap((c, i) => Array.from({ length: 15 }, (_, j) => c.send('busy', `${i}-${j}`))),
    );
    await waitFor(
      () => recs.every((r) => r.messages.length === 60),
      5000,
      'all 60 messages everywhere',
    );
  });

  it('shares presence across nodes and announces when the last connection leaves', async () => {
    const alice = client('alice', nodes[0]!.wsUrl);
    const bob = client('bob', nodes[1]!.wsUrl);
    const a = await connectAndJoin(alice, 'lobby');
    await connectAndJoin(bob, 'lobby');
    await waitFor(() => a.presence.some((m) => m.includes('bob')), 2000, 'bob online');

    bob.disconnect();
    await waitFor(() => a.presence.at(-1)?.join() === 'alice', 2000, 'bob offline');
  });

  it('only subscribes a node to a room while it has local members', async () => {
    const alice = client('alice', nodes[0]!.wsUrl);
    await connectAndJoin(alice, 'lobby');
    expect(nodes[0]!.realtime.registry.roomCount).toBe(1);
    expect(nodes[1]!.realtime.registry.roomCount).toBe(0);
    alice.leave('lobby');
    await waitFor(() => nodes[0]!.realtime.registry.roomCount === 0, 2000, 'unsubscribed');
  });

  describe('reconnection logic', () => {
    it('resumes after a network drop: missed messages are replayed exactly once', async () => {
      const alice = client('alice', nodes[0]!.wsUrl);
      // Deterministic 300ms first retry so messages can be sent while bob is away.
      const bob = client('bob', nodes[1]!.wsUrl, {
        backoff: { initialMs: 300, maxMs: 300, factor: 1 },
        random: () => 0.999,
      });
      await connectAndJoin(alice, 'lobby');
      const b = await connectAndJoin(bob, 'lobby');
      await alice.send('lobby', 'before');
      await waitFor(() => b.messages.length === 1);

      bob.simulateNetworkDrop();
      expect(bob.state).toBe('reconnecting');
      for (const text of ['missed-1', 'missed-2', 'missed-3']) await alice.send('lobby', text);

      await waitFor(() => b.joined.length === 2, 3000, 'rejoin');
      expect(b.joined[1]).toMatchObject({ resumed: true, history: 3 });
      expect(b.messages).toEqual(['before', 'missed-1', 'missed-2', 'missed-3']);
    });

    it('resumes even if the client had received nothing before the drop (empty-room cursor)', async () => {
      const alice = client('alice', nodes[0]!.wsUrl);
      const bob = client('bob', nodes[1]!.wsUrl, {
        backoff: { initialMs: 300, maxMs: 300, factor: 1 },
        random: () => 0.999,
      });
      await connectAndJoin(alice, 'quiet');
      const b = await connectAndJoin(bob, 'quiet');

      bob.simulateNetworkDrop();
      await alice.send('quiet', 'first ever message');

      await waitFor(() => b.joined.length === 2, 3000, 'rejoin');
      expect(b.joined[1]).toMatchObject({ resumed: true, history: 1 });
      expect(b.messages).toEqual(['first ever message']);
    });

    it('queues messages sent while offline and delivers them once after reconnecting', async () => {
      const alice = client('alice', nodes[0]!.wsUrl);
      const bob = client('bob', nodes[1]!.wsUrl, {
        backoff: { initialMs: 200, maxMs: 200, factor: 1 },
        random: () => 0.999,
      });
      const a = await connectAndJoin(alice, 'lobby');
      await connectAndJoin(bob, 'lobby');

      bob.simulateNetworkDrop();
      const sent = bob.send('lobby', 'written offline');
      expect(bob.pendingCount).toBe(1);

      await expect(sent).resolves.toMatchObject({ duplicate: false });
      await waitFor(() => a.messages.length === 1);
      await new Promise((r) => setTimeout(r, 100));
      expect(a.messages).toEqual(['written offline']);
      expect(bob.pendingCount).toBe(0);
    });

    it('graceful shutdown: clients get 1012 and fail over to another node without losing messages', async () => {
      const alice = client('alice', nodes[1]!.wsUrl);
      // Like a load balancer: route to the first node that isn't draining.
      const lb = () => nodes.find((n) => !n.realtime.isDraining)!.wsUrl;
      const bob = client('bob', lb);
      await connectAndJoin(alice, 'lobby');
      const b = await connectAndJoin(bob, 'lobby');
      expect(b.welcomes).toEqual(['node-1']);

      const shutdown = nodes[0]!.stop();
      await waitFor(() => b.closes.includes(CloseCode.SERVICE_RESTART), 2000, '1012');
      await alice.send('lobby', 'during failover');
      await shutdown;

      await waitFor(() => b.welcomes.length === 2 && b.joined.length === 2, 3000, 'failover');
      expect(b.welcomes[1]).toBe('node-2');
      await waitFor(() => b.messages.includes('during failover'), 2000, 'replay');
      expect(b.messages.filter((m) => m === 'during failover')).toHaveLength(1);
    });

    it('reconnects with a FRESH token when the server closes for token expiry (4001)', async () => {
      const refreshes: boolean[] = [];
      const c = client('carol', nodes[0]!.wsUrl, {
        getToken: async ({ forceRefresh }: { forceRefresh: boolean }) => {
          refreshes.push(forceRefresh);
          return tokens.issue('carol', refreshes.length === 1 ? 1 : 900).token; // first token lives 1s
        },
      });
      const r = await connectAndJoin(c, 'lobby');
      await waitFor(() => r.closes.includes(CloseCode.TOKEN_EXPIRED), 3000, '4001');
      await waitFor(() => r.welcomes.length === 2, 3000, 'reconnected');
      expect(refreshes).toEqual([false, true]);
    });

    it('backs off with growing delays while the server is unreachable', async () => {
      const delays: number[] = [];
      // A port that was just released, so nothing is listening on it.
      const probe = createServer();
      await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve));
      const { port } = probe.address() as AddressInfo;
      await new Promise((resolve) => probe.close(resolve));
      const c = client('dave', `ws://127.0.0.1:${port}/ws`, { random: () => 0.999 });
      c.on('reconnecting', (r) => delays.push(r.delayMs));
      c.connect();
      await waitFor(() => delays.length >= 5, 5000, 'retries');
      expect(delays.slice(0, 5)).toEqual([19, 39, 79, 159, 199]); // 20*2^n with full jitter (random ~1), capped at 200
    });

    it('stops reconnecting after a non-retryable close (policy violation)', async () => {
      await Promise.all(nodes.map((n) => n.stop()));
      nodes = await startMemoryCluster(1, {
        rateLimit: { capacity: 2, refillPerSecond: 0.001 },
        maxRateLimitViolations: 2,
      });
      const c = client('eve', nodes[0]!.wsUrl);
      const r = await connectAndJoin(c, 'lobby'); // first ping + join use both tokens
      for (let i = 0; i < 5; i++) c.typing('lobby');
      await waitFor(() => c.state === 'closed', 2000, 'closed');
      expect(r.closes).toEqual([CloseCode.POLICY_VIOLATION]);
    });
  });

  describe('connection management', () => {
    it('terminates connections that stop answering heartbeats', async () => {
      await Promise.all(nodes.map((n) => n.stop()));
      nodes = await startMemoryCluster(1, { heartbeatIntervalMs: 100 });
      const { ws } = await rawConnect(`${nodes[0]!.wsUrl}?token=${tokens.issue('zombie').token}`, {
        autoPong: false,
      });
      const code = await new Promise<number>((resolve) => ws.once('close', resolve));
      expect(code).toBe(1006); // terminated, no close frame
      await waitFor(() => nodes[0]!.realtime.registry.size === 0, 1000, 'registry cleanup');
    });

    it('keeps healthy connections alive across heartbeats', async () => {
      await Promise.all(nodes.map((n) => n.stop()));
      nodes = await startMemoryCluster(1, { heartbeatIntervalMs: 50 });
      const { ws } = await rawConnect(`${nodes[0]!.wsUrl}?token=${tokens.issue('alive').token}`);
      await new Promise((r) => setTimeout(r, 300));
      expect(ws.readyState).toBe(ws.OPEN);
      ws.close();
    });

    it('limits concurrent connections per user', async () => {
      const token = tokens.issue('greedy').token;
      const sockets = await Promise.all(
        Array.from({ length: 5 }, () => rawConnect(`${nodes[0]!.wsUrl}?token=${token}`)),
      );
      await expect(rawConnect(`${nodes[0]!.wsUrl}?token=${token}`)).rejects.toThrow('HTTP 429');
      sockets.forEach(({ ws }) => ws.close());
    });

    it('rejects new connections while draining', async () => {
      void nodes[0]!.realtime.shutdown(10);
      await expect(
        rawConnect(`${nodes[0]!.wsUrl}?token=${tokens.issue('late').token}`),
      ).rejects.toThrow('HTTP 503');
      const ready = await fetch(`${nodes[0]!.baseUrl}/health/ready`);
      expect(ready.status).toBe(503);
    });
  });
});
