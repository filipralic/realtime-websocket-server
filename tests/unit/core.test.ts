import { describe, expect, it, vi } from 'vitest';
import { TokenService } from '../../src/auth/token-service.js';
import { clientMessageSchema } from '../../src/protocol/schemas.js';
import { CloseCode, compareMessageIds } from '../../src/protocol/types.js';
import { MemoryDedup, MemoryHistory, MemoryPresence } from '../../src/scaling/memory.js';
import { Connection } from '../../src/server/connection.js';
import { ConnectionRegistry } from '../../src/server/connection-registry.js';
import { TokenBucket } from '../../src/server/rate-limiter.js';

describe('TokenBucket', () => {
  it('allows a burst up to capacity, then refills over time', () => {
    let now = 0;
    const bucket = new TokenBucket(3, 2, () => now);
    expect([1, 2, 3, 4].map(() => bucket.tryTake())).toEqual([true, true, true, false]);
    now += 500; // +1 token at 2/s
    expect(bucket.tryTake()).toBe(true);
    expect(bucket.tryTake()).toBe(false);
  });
});

describe('TokenService', () => {
  const tokens = new TokenService('unit-secret-unit-secret-unit-secret!!', 60);
  it('round-trips claims', () => {
    const { token, expiresAt } = tokens.issue('alice');
    const claims = tokens.verify(token);
    expect(claims.userId).toBe('alice');
    expect(Math.abs(claims.expiresAt - expiresAt)).toBeLessThan(1000);
  });
  it('rejects tampered and foreign tokens', () => {
    const other = new TokenService('another-secret-another-secret-12345', 60);
    expect(() => tokens.verify(other.issue('mallory').token)).toThrow('Invalid or expired');
    expect(() => tokens.verify('a.b.c')).toThrow();
  });
});

describe('protocol', () => {
  it('orders stream ids numerically, not lexically', () => {
    expect(compareMessageIds('9-0', '10-0')).toBeLessThan(0);
    expect(compareMessageIds('10-2', '10-10')).toBeLessThan(0);
    expect(compareMessageIds('10-1', '10-1')).toBe(0);
  });

  it.each([
    [{ type: 'join', room: 'ok_room-1' }, true],
    [{ type: 'join', room: 'r', since: '123-0' }, true],
    [{ type: 'join', room: 'r', since: 'nope' }, false],
    [{ type: 'join', room: '../etc' }, false],
    [{ type: 'message', room: 'r', text: '   ', clientMsgId: '12345678' }, false],
    [{ type: 'message', room: 'r', text: 'hi', clientMsgId: 'short' }, false],
    [{ type: 'explode' }, false],
  ])('validates %j -> %s', (frame, valid) => {
    expect(clientMessageSchema.safeParse(frame).success).toBe(valid);
  });
});

describe('in-memory adapters', () => {
  it('history returns messages strictly after a cursor, in order', async () => {
    const h = new MemoryHistory();
    const ids = [];
    for (const text of ['a', 'b', 'c'])
      ids.push(
        (
          await h.appendAndPublish(
            'r',
            { room: 'r', from: 'u', text, ts: 0, clientMsgId: text },
            'room:r',
          )
        ).id,
      );
    expect((await h.range('r', ids[0], 10)).map((m) => m.text)).toEqual(['b', 'c']);
    expect((await h.range('r', undefined, 2)).map((m) => m.text)).toEqual(['b', 'c']);
    expect(compareMessageIds(ids[0]!, ids[1]!)).toBeLessThan(0);
  });

  it('presence entries expire (a crashed node stops refreshing them)', async () => {
    vi.useFakeTimers();
    const p = new MemoryPresence();
    await p.add('r', 'alice', 'c1', 1000);
    await p.add('r', 'alice', 'c2', 5000); // second tab
    await p.add('r', 'bob', 'c3', 1000);
    expect(await p.members('r')).toEqual(['alice', 'bob']);
    vi.advanceTimersByTime(2000);
    expect(await p.members('r')).toEqual(['alice']);
    vi.useRealTimers();
  });

  it('dedup returns the previous value for a repeated key', async () => {
    const d = new MemoryDedup();
    expect(await d.putIfAbsent('k', 'pending', 1000)).toBeNull();
    await d.put('k', '1-0', 1000);
    expect(await d.putIfAbsent('k', 'pending', 1000)).toBe('1-0');
  });
});

describe('Connection & registry', () => {
  const fakeWs = (bufferedAmount = 0) =>
    ({ readyState: 1, bufferedAmount, send: vi.fn(), close: vi.fn() }) as never;
  const limits = { maxBufferedBytes: 1000, rateLimit: { capacity: 1, refillPerSecond: 1 } };

  it('disconnects slow consumers instead of buffering without bound', () => {
    const ws = fakeWs(5000) as { send: ReturnType<typeof vi.fn>; close: ReturnType<typeof vi.fn> };
    const conn = new Connection('c1', 'u1', ws as never, limits, () => undefined);
    expect(conn.send({ type: 'pong', t: 1, nodeId: 'n' })).toBe(false);
    expect(ws.send).not.toHaveBeenCalled();
    expect(ws.close).toHaveBeenCalledWith(CloseCode.SLOW_CONSUMER, 'Slow consumer');
  });

  it('tracks first/last local member per room (drives broker subscribe/unsubscribe)', () => {
    const reg = new ConnectionRegistry();
    const a = new Connection('a', 'u1', fakeWs(), limits, () => undefined);
    const b = new Connection('b', 'u1', fakeWs(), limits, () => undefined);
    reg.add(a);
    reg.add(b);
    expect(reg.countForUser('u1')).toBe(2);
    expect(reg.joinRoom('r', a)).toBe(true);
    expect(reg.joinRoom('r', b)).toBe(false);
    expect(reg.leaveRoom('r', a)).toBe(false);
    expect(reg.leaveRoom('r', b)).toBe(true);
  });
});
