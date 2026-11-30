import { WebSocket } from 'ws';
import { CloseCode, type ServerMessage } from '../protocol/types.js';
import { TokenBucket } from './rate-limiter.js';

export interface ConnectionLimits {
  maxBufferedBytes: number;
  rateLimit: { capacity: number; refillPerSecond: number };
}

/** One authenticated socket plus the per-connection state this node tracks for it. */
export class Connection {
  readonly rooms = new Set<string>();
  readonly limiter: TokenBucket;
  readonly connectedAt = Date.now();
  /** Set to false before each server ping; a pong sets it back. Still false at the next tick = dead. */
  alive = true;
  rateLimitViolations = 0;
  tokenExpiryTimer?: NodeJS.Timeout;
  /**
   * Frames from one connection are processed strictly in order (handlers are async).
   * Without this, two quick messages could be stored out of order, and a retried
   * duplicate could be acknowledged before the original.
   */
  private queue: Promise<void> = Promise.resolve();

  enqueue(task: () => Promise<void>): Promise<void> {
    this.queue = this.queue.then(task, task);
    return this.queue;
  }

  constructor(
    readonly id: string,
    readonly userId: string,
    readonly ws: WebSocket,
    private readonly limits: ConnectionLimits,
    private readonly onSent: () => void,
  ) {
    this.limiter = new TokenBucket(limits.rateLimit.capacity, limits.rateLimit.refillPerSecond);
  }

  get isOpen(): boolean {
    return this.ws.readyState === WebSocket.OPEN;
  }

  /**
   * Backpressure: if the client isn't reading fast enough, the kernel/ws send buffer grows.
   * Rather than letting one slow consumer exhaust server memory, disconnect it; the client
   * reconnects and resumes from its last seen message id, so nothing is lost.
   */
  send(message: ServerMessage): boolean {
    if (!this.isOpen) return false;
    if (this.ws.bufferedAmount > this.limits.maxBufferedBytes) {
      this.close(CloseCode.SLOW_CONSUMER, 'Slow consumer');
      return false;
    }
    this.ws.send(JSON.stringify(message));
    this.onSent();
    return true;
  }

  close(code: number, reason: string): void {
    if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
      this.ws.close(code, reason);
    }
  }
}
