import {
  CloseCode,
  compareMessageIds,
  NON_RETRYABLE_CLOSE_CODES,
  type ChatMessage,
  type ClientMessage,
  type ServerMessage,
} from '../protocol/types.js';
import { computeBackoff, DEFAULT_BACKOFF, type BackoffOptions } from './backoff.js';

export type ConnectionState = 'idle' | 'connecting' | 'open' | 'reconnecting' | 'closed';

export interface RealtimeClientOptions {
  /** WebSocket URL (or a function, e.g. to rotate between nodes). The token is appended as ?token=. */
  url: string | (() => string);
  /** Called before EVERY connection attempt. `forceRefresh` is true after the server said the token expired. */
  getToken: (opts: { forceRefresh: boolean }) => Promise<string>;
  backoff?: Partial<BackoffOptions>;
  /** App-level heartbeat: browsers can't see protocol pings, so the client checks liveness itself. */
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  /** Give up on a connection attempt that hasn't been welcomed within this time. */
  connectTimeoutMs?: number;
  /** Max messages kept in the outbox while offline. */
  maxOutbox?: number;
  WebSocketImpl?: typeof WebSocket;
  random?: () => number;
}

interface Events {
  state: ConnectionState;
  welcome: Extract<ServerMessage, { type: 'welcome' }>;
  joined: Extract<ServerMessage, { type: 'joined' }>;
  message: ChatMessage;
  presence: Extract<ServerMessage, { type: 'presence' }>;
  typing: Extract<ServerMessage, { type: 'typing' }>;
  ack: Extract<ServerMessage, { type: 'ack' }>;
  error: Extract<ServerMessage, { type: 'error' }> | { type: 'client-error'; message: string };
  close: { code: number; reason: string };
  reconnecting: { attempt: number; delayMs: number; code: number };
  latency: { ms: number; nodeId: string };
}
type Handler<K extends keyof Events> = (payload: Events[K]) => void;

interface PendingMessage {
  frame: Extract<ClientMessage, { type: 'message' }>;
  resolve: (ack: Events['ack']) => void;
}

/**
 * Resilient WebSocket client (works in browsers and Node.js >= 22).
 *
 * Reconnection logic:
 *  - exponential backoff with full jitter; the counter only resets once a connection is
 *    healthy (welcome received), so a flapping server doesn't cause a reconnect storm;
 *  - close codes decide the strategy: 1012 (server restart) reconnects almost immediately,
 *    4001 (token expired) fetches a fresh token first, 1008 (policy) stops for good;
 *  - an app-level heartbeat detects half-open connections that TCP would keep "open" forever.
 *
 * No lost or duplicated messages across reconnects:
 *  - RESUME: the client remembers the last message id per room and re-joins with `since`,
 *    so the server replays exactly what was missed; anything already seen is skipped;
 *  - OUTBOX: messages sent while offline (or not yet acknowledged) are kept and re-sent after
 *    reconnecting; the server de-duplicates them by `clientMsgId`.
 */
export class RealtimeClient {
  private ws?: WebSocket;
  private _state: ConnectionState = 'idle';
  private attempt = 0;
  private forceTokenRefresh = false;
  private manualClose = false;
  private reconnectTimer?: ReturnType<typeof setTimeout>;
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private heartbeatDeadline?: ReturnType<typeof setTimeout>;
  private connectTimer?: ReturnType<typeof setTimeout>;
  private readonly rooms = new Set<string>();
  private readonly lastSeen = new Map<string, string>();
  private readonly outbox = new Map<string, PendingMessage>();
  private readonly handlers = new Map<keyof Events, Set<Handler<never>>>();
  private readonly o: Required<Omit<RealtimeClientOptions, 'backoff'>> & {
    backoff: BackoffOptions;
  };
  /** Info from the most recent welcome. */
  session?: Events['welcome'];

  constructor(options: RealtimeClientOptions) {
    this.o = {
      heartbeatIntervalMs: 20_000,
      heartbeatTimeoutMs: 10_000,
      connectTimeoutMs: 10_000,
      maxOutbox: 100,
      WebSocketImpl: globalThis.WebSocket,
      random: Math.random,
      ...options,
      backoff: { ...DEFAULT_BACKOFF, ...options.backoff },
    };
    if (typeof window !== 'undefined') {
      // Network came back: don't wait for the backoff timer.
      window.addEventListener('online', () => {
        if (this._state === 'reconnecting') this.reconnectNow();
      });
    }
  }

  get state(): ConnectionState {
    return this._state;
  }

  get pendingCount(): number {
    return this.outbox.size;
  }

  on<K extends keyof Events>(event: K, handler: Handler<K>): () => void {
    const set = this.handlers.get(event) ?? new Set();
    set.add(handler as Handler<never>);
    this.handlers.set(event, set);
    return () => set.delete(handler as Handler<never>);
  }

  private emit<K extends keyof Events>(event: K, payload: Events[K]): void {
    for (const h of this.handlers.get(event) ?? []) (h as Handler<K>)(payload);
  }

  private setState(state: ConnectionState): void {
    if (this._state === state) return;
    this._state = state;
    this.emit('state', state);
  }

  // ------------------------------------------------------------------ public API

  connect(): void {
    this.manualClose = false;
    if (this._state === 'connecting' || this._state === 'open') return;
    void this.open();
  }

  /** Close for good (no reconnect). */
  disconnect(): void {
    this.manualClose = true;
    clearTimeout(this.reconnectTimer);
    clearTimeout(this.connectTimer);
    this.stopHeartbeat();
    this.ws?.close(CloseCode.NORMAL, 'Client disconnect');
    this.setState('closed');
  }

  join(room: string): void {
    this.rooms.add(room);
    this.sendFrame({
      type: 'join',
      room,
      ...(this.lastSeen.has(room) ? { since: this.lastSeen.get(room)! } : {}),
    });
  }

  leave(room: string): void {
    this.rooms.delete(room);
    this.lastSeen.delete(room);
    this.sendFrame({ type: 'leave', room });
  }

  /** Resolves when the server has durably stored the message - even if that happens after a reconnect. */
  send(room: string, text: string): Promise<Events['ack']> {
    if (this.outbox.size >= this.o.maxOutbox) {
      return Promise.reject(new Error('Outbox full: too many unacknowledged messages'));
    }
    const frame = { type: 'message' as const, room, text, clientMsgId: crypto.randomUUID() };
    return new Promise((resolve) => {
      this.outbox.set(frame.clientMsgId, { frame, resolve });
      this.sendFrame(frame);
    });
  }

  typing(room: string): void {
    this.sendFrame({ type: 'typing', room });
  }

  /** Simulates a network drop (no close handshake) - used by the demo page and tests. */
  simulateNetworkDrop(): void {
    this.dropConnection(CloseCode.HEARTBEAT_TIMEOUT, 'Simulated network drop');
  }

  // ------------------------------------------------------------------ connection

  private async open(): Promise<void> {
    this.setState(
      this.attempt === 0 && this._state !== 'reconnecting' ? 'connecting' : 'reconnecting',
    );
    let token: string;
    try {
      token = await this.o.getToken({ forceRefresh: this.forceTokenRefresh });
      this.forceTokenRefresh = false;
    } catch (err) {
      this.emit('error', {
        type: 'client-error',
        message: `getToken failed: ${(err as Error).message}`,
      });
      return this.scheduleReconnect(CloseCode.TRY_AGAIN_LATER);
    }
    if (this.manualClose) return;

    const base = typeof this.o.url === 'function' ? this.o.url() : this.o.url;
    const url = `${base}${base.includes('?') ? '&' : '?'}token=${encodeURIComponent(token)}`;
    let ws: WebSocket;
    try {
      ws = new this.o.WebSocketImpl(url);
    } catch (err) {
      // The constructor itself can throw (invalid URL, blocked port...): still keep retrying.
      this.emit('error', {
        type: 'client-error',
        message: `connect failed: ${(err as Error).message}`,
      });
      return this.scheduleReconnect(CloseCode.TRY_AGAIN_LATER);
    }
    this.ws = ws;

    ws.onmessage = (event) => this.onFrame(String(event.data));
    ws.onclose = (event) => {
      if (this.ws !== ws) return; // a socket we already abandoned
      this.handleClose(event.code, event.reason);
    };
    // Per spec 'error' is followed by 'close', but some runtimes (e.g. Node 22's WebSocket on a
    // refused connection) only fire 'error'. Treat it as fatal for this socket either way.
    ws.onerror = () => {
      if (this.ws === ws) this.dropConnection(1006, 'Connection error');
    };
    // Last line of defence: an attempt that hangs (blackholed SYN, stuck proxy) is abandoned.
    clearTimeout(this.connectTimer);
    this.connectTimer = setTimeout(() => {
      if (this.ws === ws && this._state !== 'open')
        this.dropConnection(CloseCode.CONNECT_TIMEOUT, 'Connect timeout');
    }, this.o.connectTimeoutMs);
  }

  private onOpenAndWelcomed(welcome: Events['welcome']): void {
    clearTimeout(this.connectTimer);
    this.session = welcome;
    this.attempt = 0; // healthy connection: reset backoff
    this.setState('open');
    this.startHeartbeat();
    this.emit('welcome', welcome);
    // Re-join rooms (with resume cursors). Pending messages are flushed per room once joined.
    for (const room of this.rooms) {
      this.sendFrame({
        type: 'join',
        room,
        ...(this.lastSeen.has(room) ? { since: this.lastSeen.get(room)! } : {}),
      });
    }
  }

  private handleClose(code: number, reason: string): void {
    clearTimeout(this.connectTimer);
    this.stopHeartbeat();
    this.ws = undefined;
    this.emit('close', { code, reason });
    if (this.manualClose) return this.setState('closed');
    if (NON_RETRYABLE_CLOSE_CODES.has(code)) {
      this.emit('error', {
        type: 'client-error',
        message: `Server closed connection permanently: ${reason || code}`,
      });
      return this.setState('closed');
    }
    if (code === CloseCode.TOKEN_EXPIRED) this.forceTokenRefresh = true;
    this.scheduleReconnect(code);
  }

  /** Abandon the current socket immediately (half-open connections may never fire 'close'). */
  private dropConnection(code: number, reason: string): void {
    const ws = this.ws;
    if (!ws) return;
    this.ws = undefined;
    ws.onclose = null;
    ws.onmessage = null;
    ws.onerror = null;
    try {
      ws.close(); // abandon; no close code needed for a socket we're discarding
    } catch {
      /* already closing */
    }
    this.handleClose(code, reason);
  }

  private scheduleReconnect(code: number): void {
    this.setState('reconnecting');
    const delayMs =
      code === CloseCode.SERVICE_RESTART || code === CloseCode.TOKEN_EXPIRED
        ? // Planned events: reconnect fast, but still spread clients over a short window.
          Math.floor(this.o.random() * 1000)
        : computeBackoff(this.attempt, this.o.backoff, this.o.random);
    this.attempt++;
    this.emit('reconnecting', { attempt: this.attempt, delayMs, code });
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = setTimeout(() => void this.open(), delayMs);
  }

  private reconnectNow(): void {
    clearTimeout(this.reconnectTimer);
    void this.open();
  }

  // ------------------------------------------------------------------ heartbeat

  private startHeartbeat(): void {
    this.stopHeartbeat();
    const beat = () => {
      this.sendFrame({ type: 'ping', t: Date.now() });
      clearTimeout(this.heartbeatDeadline);
      this.heartbeatDeadline = setTimeout(
        () => this.dropConnection(CloseCode.HEARTBEAT_TIMEOUT, 'Heartbeat timeout'),
        this.o.heartbeatTimeoutMs,
      );
    };
    beat(); // immediate first measurement of round-trip latency
    this.heartbeatTimer = setInterval(beat, this.o.heartbeatIntervalMs);
  }

  private stopHeartbeat(): void {
    clearInterval(this.heartbeatTimer);
    clearTimeout(this.heartbeatDeadline);
  }

  // ------------------------------------------------------------------ frames

  private sendFrame(frame: ClientMessage): void {
    // Only an OPEN socket that has been welcomed is usable; otherwise state is replayed on reconnect.
    if (this._state === 'open' && this.ws?.readyState === 1) this.ws.send(JSON.stringify(frame));
  }

  private onFrame(raw: string): void {
    let msg: ServerMessage;
    try {
      msg = JSON.parse(raw) as ServerMessage;
    } catch {
      return;
    }
    switch (msg.type) {
      case 'welcome':
        return this.onOpenAndWelcomed(msg);
      case 'joined':
        for (const m of msg.history) this.acceptMessage(m);
        // Always hold a cursor after joining - even for an empty room ("0-0") - so the next
        // reconnect RESUMES instead of re-joining fresh and getting only the latest N messages.
        if (!this.lastSeen.has(msg.room)) this.lastSeen.set(msg.room, '0-0');
        this.emit('joined', msg);
        // Flush the outbox for this room: un-acked messages are re-sent, the server de-dups.
        for (const { frame } of this.outbox.values())
          if (frame.room === msg.room) this.sendFrame(frame);
        return;
      case 'message':
        return this.acceptMessage(msg.message);
      case 'ack': {
        const pending = this.outbox.get(msg.clientMsgId);
        if (pending && msg.id) {
          this.outbox.delete(msg.clientMsgId);
          pending.resolve(msg);
        }
        return this.emit('ack', msg);
      }
      case 'pong':
        clearTimeout(this.heartbeatDeadline);
        return this.emit('latency', { ms: Date.now() - msg.t, nodeId: msg.nodeId });
      case 'presence':
        return this.emit('presence', msg);
      case 'typing':
        return this.emit('typing', msg);
      case 'error':
        return this.emit('error', msg);
      case 'left':
        return;
    }
  }

  /** De-duplicates by id (history replay and live delivery can overlap) and advances the resume cursor. */
  private acceptMessage(message: ChatMessage): void {
    const last = this.lastSeen.get(message.room);
    if (last && compareMessageIds(message.id, last) <= 0) return;
    this.lastSeen.set(message.room, message.id);
    this.emit('message', message);
  }
}
