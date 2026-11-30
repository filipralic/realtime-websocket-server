import { afterEach, describe, expect, it, vi } from 'vitest';
import { RealtimeClient } from '../../src/client/realtime-client.js';
import { CloseCode } from '../../src/protocol/types.js';

/** Minimal stand-in for a WebSocket whose behaviour each test scripts. */
class FakeSocket {
  static instances: FakeSocket[] = [];
  readyState = 0;
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  constructor(readonly url: string) {
    FakeSocket.instances.push(this);
  }
  send = vi.fn();
  close = vi.fn();
}

const client = (overrides = {}) =>
  new RealtimeClient({
    url: 'ws://test/ws',
    getToken: async () => 'tkn',
    WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
    backoff: { initialMs: 100, maxMs: 1000, factor: 2 },
    random: () => 0.5,
    connectTimeoutMs: 1000,
    ...overrides,
  });

describe('RealtimeClient connection failures', () => {
  afterEach(() => {
    FakeSocket.instances = [];
    vi.useRealTimers();
  });

  it('reconnects when a runtime fires only "error" (no "close"), e.g. Node 22 on ECONNREFUSED', async () => {
    vi.useFakeTimers();
    const c = client();
    const delays: number[] = [];
    c.on('reconnecting', (r) => delays.push(r.delayMs));
    c.connect();
    await vi.advanceTimersByTimeAsync(0);
    FakeSocket.instances[0]!.onerror!();
    expect(c.state).toBe('reconnecting');
    expect(delays).toEqual([50]); // random 0.5 * 100ms

    await vi.advanceTimersByTimeAsync(50);
    expect(FakeSocket.instances).toHaveLength(2);
    expect(FakeSocket.instances[1]!.url).toBe('ws://test/ws?token=tkn');
  });

  it('abandons an attempt that never completes (connect timeout)', async () => {
    vi.useFakeTimers();
    const c = client();
    const closes: number[] = [];
    c.on('close', (e) => closes.push(e.code));
    c.connect();
    await vi.advanceTimersByTimeAsync(1000);
    expect(closes).toEqual([CloseCode.CONNECT_TIMEOUT]);
    expect(c.state).toBe('reconnecting');
  });

  it('keeps retrying when the WebSocket constructor throws', async () => {
    vi.useFakeTimers();
    let calls = 0;
    const Throwing = function () {
      calls++;
      throw new SyntaxError('bad url');
    } as unknown as typeof WebSocket;
    const c = client({ WebSocketImpl: Throwing });
    c.connect();
    await vi.advanceTimersByTimeAsync(2000);
    expect(calls).toBeGreaterThan(2);
    expect(c.state).toBe('reconnecting');
  });

  it('does not reconnect after an explicit disconnect()', async () => {
    vi.useFakeTimers();
    const c = client();
    c.connect();
    await vi.advanceTimersByTimeAsync(0);
    c.disconnect();
    await vi.advanceTimersByTimeAsync(5000);
    expect(FakeSocket.instances).toHaveLength(1);
    expect(c.state).toBe('closed');
  });
});
