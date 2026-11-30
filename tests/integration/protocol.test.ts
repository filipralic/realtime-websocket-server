import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { ServerMessage } from '../../src/protocol/types.js';
import { startMemoryCluster, tokens, waitFor, type TestNode } from '../helpers/cluster.js';
import { rawConnect } from '../helpers/raw-socket.js';

describe('handshake authentication & protocol', () => {
  let node: TestNode;
  let restricted: TestNode;

  beforeAll(async () => {
    node = (await startMemoryCluster(1, { rateLimit: { capacity: 5, refillPerSecond: 1 } }))[0]!;
    restricted = (await startMemoryCluster(1, { allowedOrigins: ['https://app.example.com'] }))[0]!;
  });
  afterAll(async () => {
    await node.stop();
    await restricted.stop();
  });

  const connect = (user = 'alice') => rawConnect(`${node.wsUrl}?token=${tokens.issue(user).token}`);
  const nextOf = async (frames: ServerMessage[], type: ServerMessage['type'], from = 0) => {
    await waitFor(() => frames.slice(from).some((f) => f.type === type), 2000, type);
    return frames.slice(from).find((f) => f.type === type)!;
  };

  describe('authentication (before the upgrade is accepted)', () => {
    it('rejects a missing token with HTTP 401', async () => {
      await expect(rawConnect(node.wsUrl)).rejects.toThrow('HTTP 401');
    });

    it('rejects an invalid or expired token with HTTP 401', async () => {
      await expect(rawConnect(`${node.wsUrl}?token=garbage`)).rejects.toThrow('HTTP 401');
      const expired = tokens.issue('bob', -10).token;
      await expect(rawConnect(`${node.wsUrl}?token=${expired}`)).rejects.toThrow('HTTP 401');
    });

    it('accepts the token in an Authorization header (non-browser clients)', async () => {
      const { ws, frames } = await rawConnect(node.wsUrl, {
        headers: { authorization: `Bearer ${tokens.issue('svc').token}` },
      });
      expect(await nextOf(frames, 'welcome')).toMatchObject({ userId: 'svc', nodeId: 'node-1' });
      ws.close();
    });

    it('rejects foreign origins (Cross-Site WebSocket Hijacking protection)', async () => {
      const token = tokens.issue('alice').token;
      await expect(
        rawConnect(`${restricted.wsUrl}?token=${token}`, {
          headers: { origin: 'https://evil.example' },
        }),
      ).rejects.toThrow('HTTP 403');
      const ok = await rawConnect(`${restricted.wsUrl}?token=${token}`, {
        headers: { origin: 'https://app.example.com' },
      });
      ok.ws.close();
    });
  });

  describe('frames', () => {
    it('validates every inbound frame', async () => {
      const { ws, frames } = await connect();
      ws.send('not json');
      ws.send(JSON.stringify({ type: 'join', room: 'bad room!' }));
      await waitFor(() => frames.filter((f) => f.type === 'error').length === 2);
      expect(
        frames.filter((f) => f.type === 'error').map((f) => (f as { code: string }).code),
      ).toEqual(['INVALID_MESSAGE', 'INVALID_MESSAGE']);
      ws.close();
    });

    it('requires joining a room before posting to it', async () => {
      const { ws, frames } = await connect();
      ws.send(
        JSON.stringify({ type: 'message', room: 'secret', text: 'hi', clientMsgId: 'abcdefgh-1' }),
      );
      expect(await nextOf(frames, 'error')).toMatchObject({
        code: 'NOT_IN_ROOM',
        ref: 'abcdefgh-1',
      });
      ws.close();
    });

    it('de-duplicates retried messages by clientMsgId (exactly-once storage)', async () => {
      const sender = await connect('alice');
      const listener = await connect('bob');
      for (const s of [sender, listener]) {
        s.ws.send(JSON.stringify({ type: 'join', room: 'dedup' }));
        await nextOf(s.frames, 'joined');
      }
      const frame = JSON.stringify({
        type: 'message',
        room: 'dedup',
        text: 'once',
        clientMsgId: 'retry-me-123',
      });
      sender.ws.send(frame);
      sender.ws.send(frame);
      await waitFor(() => sender.frames.filter((f) => f.type === 'ack').length === 2);
      const acks = sender.frames.filter((f) => f.type === 'ack') as Extract<
        ServerMessage,
        { type: 'ack' }
      >[];
      expect(acks.map((a) => a.duplicate)).toEqual([false, true]);
      expect(acks[1]!.id).toBe(acks[0]!.id);
      await new Promise((r) => setTimeout(r, 100));
      expect(listener.frames.filter((f) => f.type === 'message')).toHaveLength(1);
      sender.ws.close();
      listener.ws.close();
    });

    it('rate-limits each connection with a token bucket', async () => {
      const { ws, frames } = await connect('spammer');
      for (let i = 0; i < 10; i++) ws.send(JSON.stringify({ type: 'ping', t: i }));
      await waitFor(
        () => frames.filter((f) => f.type === 'pong' || f.type === 'error').length === 10,
      );
      expect(frames.filter((f) => f.type === 'pong')).toHaveLength(5);
      expect(frames.filter((f) => f.type === 'error' && f.code === 'RATE_LIMITED')).toHaveLength(5);
      ws.close();
    });

    it('rejects oversized frames (maxPayload)', async () => {
      const { ws } = await connect('big');
      ws.send('x'.repeat(20 * 1024));
      const code = await new Promise<number>((resolve) => ws.once('close', resolve));
      expect(code).toBe(1009); // Message Too Big
    });

    it('sends recent history on join', async () => {
      const a = await connect('hist');
      a.ws.send(JSON.stringify({ type: 'join', room: 'history' }));
      await nextOf(a.frames, 'joined');
      for (let i = 0; i < 3; i++) {
        a.ws.send(
          JSON.stringify({
            type: 'message',
            room: 'history',
            text: `m${i}`,
            clientMsgId: `history-msg-${i}`,
          }),
        );
      }
      await waitFor(() => a.frames.filter((f) => f.type === 'ack').length === 3);
      const b = await connect('late');
      b.ws.send(JSON.stringify({ type: 'join', room: 'history' }));
      const joined = (await nextOf(b.frames, 'joined')) as Extract<
        ServerMessage,
        { type: 'joined' }
      >;
      expect(joined.history.map((m) => m.text)).toEqual(['m0', 'm1', 'm2']);
      expect(joined.resumed).toBe(false);
      a.ws.close();
      b.ws.close();
    });
  });

  describe('HTTP endpoints', () => {
    it('issues demo tokens with validation', async () => {
      const ok = await fetch(`${node.baseUrl}/auth/token`, {
        method: 'POST',
        body: JSON.stringify({ username: 'alice' }),
      });
      expect(tokens.verify(((await ok.json()) as { token: string }).token).userId).toBe('alice');
      const bad = await fetch(`${node.baseUrl}/auth/token`, {
        method: 'POST',
        body: JSON.stringify({ username: '<script>' }),
      });
      expect(bad.status).toBe(400);
    });

    it('exposes Prometheus metrics', async () => {
      const body = await (await fetch(`${node.baseUrl}/metrics`)).text();
      expect(body).toContain('ws_connections{node="node-1"}');
      expect(body).toContain('ws_upgrade_requests_total');
      expect(body).toContain('ws_delivery_latency_seconds_bucket');
    });

    it('serves the demo client', async () => {
      const res = await fetch(`${node.baseUrl}/`);
      expect(res.status).toBe(200);
      expect(await res.text()).toContain('RealtimeClient');
    });
  });
});
