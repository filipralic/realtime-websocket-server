import { randomUUID } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { Logger } from 'pino';
import { WebSocketServer, type RawData, type WebSocket } from 'ws';
import { AuthError, type TokenClaims, type TokenService } from '../auth/token-service.js';
import { clientMessageSchema } from '../protocol/schemas.js';
import {
  CloseCode,
  type ChatMessage,
  type ClientMessage,
  type ErrorCode,
} from '../protocol/types.js';
import type { ScalingAdapters } from '../scaling/ports.js';
import { Connection } from './connection.js';
import { ConnectionRegistry } from './connection-registry.js';
import { createMetrics, type Metrics } from './metrics.js';

export interface RealtimeServerOptions {
  nodeId: string;
  tokens: TokenService;
  adapters: ScalingAdapters;
  logger: Logger;
  allowedOrigins: string[] | '*';
  heartbeatIntervalMs: number;
  maxConnections: number;
  maxConnectionsPerUser: number;
  maxPayloadBytes?: number;
  maxBufferedBytes?: number;
  historyLimit?: number;
  rateLimit?: { capacity: number; refillPerSecond: number };
  /** Disconnect after this many rate-limit violations. */
  maxRateLimitViolations?: number;
  dedupTtlMs?: number;
  collectDefaultMetrics?: boolean;
}

/** What travels over the broker between nodes. */
type Envelope =
  | { kind: 'message'; message: ChatMessage }
  | {
      kind: 'presence';
      room: string;
      userId: string;
      status: 'online' | 'offline';
      members: string[];
    }
  | { kind: 'typing'; room: string; userId: string };

const roomChannel = (room: string) => `room:${room}`;

/**
 * A stateless-by-design WebSocket node.
 *
 * Each node holds only its own sockets. Room fan-out goes through the broker: a node
 * subscribes to a room's channel while it has at least one local member, and delivers
 * whatever is published there to its local sockets. Any client can therefore connect to
 * ANY node (no sticky sessions) and nodes can be added or removed at will.
 */
export class RealtimeServer {
  readonly registry = new ConnectionRegistry();
  readonly metrics: Metrics;
  private readonly wss: WebSocketServer;
  private readonly heartbeat: NodeJS.Timeout;
  private draining = false;
  private readonly o: Required<Omit<RealtimeServerOptions, 'collectDefaultMetrics'>>;

  constructor(options: RealtimeServerOptions) {
    this.o = {
      maxPayloadBytes: 16 * 1024,
      maxBufferedBytes: 1024 * 1024,
      historyLimit: 50,
      rateLimit: { capacity: 20, refillPerSecond: 10 },
      maxRateLimitViolations: 50,
      dedupTtlMs: 10 * 60_000,
      ...options,
    };
    this.metrics = createMetrics(
      this.registry,
      options.nodeId,
      options.collectDefaultMetrics ?? true,
    );
    // noServer: we handle the HTTP upgrade ourselves so we can authenticate BEFORE accepting.
    this.wss = new WebSocketServer({ noServer: true, maxPayload: this.o.maxPayloadBytes });
    this.heartbeat = setInterval(() => this.tick(), this.o.heartbeatIntervalMs);
    this.heartbeat.unref();
  }

  get nodeId(): string {
    return this.o.nodeId;
  }

  get isDraining(): boolean {
    return this.draining;
  }

  // ---------------------------------------------------------------------------
  // Handshake: reject bad requests at the HTTP layer, before a socket is allocated
  // ---------------------------------------------------------------------------

  handleUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void {
    const reject = (status: number, reason: string, result: string) => {
      this.metrics.upgrades.inc({ result });
      socket.end(`HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
    };

    const url = new URL(req.url ?? '/', 'http://localhost');
    if (url.pathname !== '/ws') return reject(404, 'Not Found', 'not_found');
    if (this.draining) return reject(503, 'Service Unavailable', 'draining');

    // Cross-Site WebSocket Hijacking protection: browsers always send Origin.
    const origin = req.headers.origin;
    if (this.o.allowedOrigins !== '*' && origin && !this.o.allowedOrigins.includes(origin)) {
      return reject(403, 'Forbidden', 'bad_origin');
    }

    // Browsers can't set headers on WebSocket requests, so accept ?token= as well.
    const token =
      url.searchParams.get('token') ?? req.headers.authorization?.replace(/^Bearer /, '');
    let claims: TokenClaims;
    try {
      if (!token) throw new AuthError('missing token');
      claims = this.o.tokens.verify(token);
    } catch {
      return reject(401, 'Unauthorized', 'unauthorized');
    }

    if (this.registry.size >= this.o.maxConnections)
      return reject(503, 'Service Unavailable', 'node_full');
    if (this.registry.countForUser(claims.userId) >= this.o.maxConnectionsPerUser) {
      return reject(429, 'Too Many Requests', 'user_limit');
    }

    this.wss.handleUpgrade(req, socket, head, (ws) => {
      this.metrics.upgrades.inc({ result: 'accepted' });
      this.onConnection(ws, claims);
    });
  }

  // ---------------------------------------------------------------------------
  // Connection lifecycle
  // ---------------------------------------------------------------------------

  private onConnection(ws: WebSocket, claims: TokenClaims): void {
    const conn = new Connection(
      randomUUID(),
      claims.userId,
      ws,
      { maxBufferedBytes: this.o.maxBufferedBytes, rateLimit: this.o.rateLimit },
      () => this.metrics.sent.inc(),
    );
    this.registry.add(conn);
    const log = this.o.logger.child({ connectionId: conn.id, userId: conn.userId });
    log.info({ connections: this.registry.size }, 'connected');

    // Enforce token expiry on long-lived connections, not just at the handshake.
    conn.tokenExpiryTimer = setTimeout(
      () => conn.close(CloseCode.TOKEN_EXPIRED, 'Token expired'),
      Math.max(0, claims.expiresAt - Date.now()),
    );

    ws.on('pong', () => (conn.alive = true));
    ws.on('message', (data, isBinary) => {
      conn.alive = true;
      void conn.enqueue(() =>
        this.onMessage(conn, data, isBinary).catch((err) => {
          log.error({ err }, 'message handling failed');
          conn.send({ type: 'error', code: 'INTERNAL', message: 'Internal error' });
        }),
      );
    });
    ws.on('close', (code) => {
      this.metrics.disconnects.inc({ code: String(code) });
      log.info({ code, durationMs: Date.now() - conn.connectedAt }, 'disconnected');
      void this.cleanup(conn).catch((err) => log.error({ err }, 'cleanup failed'));
    });
    ws.on('error', (err) => log.warn({ err }, 'socket error'));

    conn.send({
      type: 'welcome',
      connectionId: conn.id,
      userId: conn.userId,
      nodeId: this.o.nodeId,
      tokenExpiresAt: claims.expiresAt,
    });
  }

  private async cleanup(conn: Connection): Promise<void> {
    clearTimeout(conn.tokenExpiryTimer);
    this.registry.remove(conn);
    await Promise.all([...conn.rooms].map((room) => this.leave(conn, room, false)));
  }

  /**
   * Heartbeat. TCP can't tell us a peer vanished (laptop lid closed, NAT timeout), so we
   * ping every interval and terminate sockets that didn't answer the previous ping.
   * The same tick refreshes presence TTLs, so if THIS node crashes, its users drop out of
   * presence on every other node within one TTL.
   */
  private tick(): void {
    const ttl = this.presenceTtl();
    for (const conn of this.registry.all()) {
      if (!conn.alive) {
        this.o.logger.info({ connectionId: conn.id }, 'heartbeat timeout, terminating');
        conn.ws.terminate();
        continue;
      }
      conn.alive = false;
      conn.ws.ping();
      for (const room of conn.rooms)
        void this.o.adapters.presence.add(room, conn.userId, conn.id, ttl);
    }
  }

  private presenceTtl(): number {
    return Math.round(this.o.heartbeatIntervalMs * 2.5);
  }

  // ---------------------------------------------------------------------------
  // Inbound frames
  // ---------------------------------------------------------------------------

  private async onMessage(conn: Connection, data: RawData, isBinary: boolean): Promise<void> {
    if (!conn.limiter.tryTake()) {
      this.metrics.rateLimited.inc();
      if (++conn.rateLimitViolations > this.o.maxRateLimitViolations) {
        conn.close(CloseCode.POLICY_VIOLATION, 'Rate limit exceeded');
      } else {
        this.error(conn, 'RATE_LIMITED', 'Too many messages, slow down');
      }
      return;
    }
    if (isBinary) return this.error(conn, 'INVALID_MESSAGE', 'Binary frames are not supported');

    let parsed: ClientMessage;
    try {
      const result = clientMessageSchema.safeParse(JSON.parse(data.toString()));
      if (!result.success) {
        return this.error(
          conn,
          'INVALID_MESSAGE',
          result.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; '),
        );
      }
      parsed = result.data;
    } catch {
      return this.error(conn, 'INVALID_MESSAGE', 'Frames must be JSON');
    }
    this.metrics.received.inc({ type: parsed.type });

    switch (parsed.type) {
      case 'ping':
        conn.send({ type: 'pong', t: parsed.t, nodeId: this.o.nodeId });
        return;
      case 'join':
        return this.join(conn, parsed.room, parsed.since);
      case 'leave':
        await this.leave(conn, parsed.room, true);
        conn.send({ type: 'left', room: parsed.room });
        return;
      case 'message':
        return this.postMessage(conn, parsed.room, parsed.text, parsed.clientMsgId);
      case 'typing':
        if (!conn.rooms.has(parsed.room))
          return this.error(conn, 'NOT_IN_ROOM', `Join ${parsed.room} first`);
        await this.publish(parsed.room, { kind: 'typing', room: parsed.room, userId: conn.userId });
        return;
    }
  }

  private async join(conn: Connection, room: string, since: string | undefined): Promise<void> {
    const { broker, presence, history } = this.o.adapters;
    const alreadyMember = conn.rooms.has(room);
    conn.rooms.add(room);
    if (this.registry.joinRoom(room, conn)) {
      await broker.subscribe(roomChannel(room), (payload) => this.deliver(room, payload));
    }
    await presence.add(room, conn.userId, conn.id, this.presenceTtl());

    // Subscribe FIRST, then read history: a message published in between may arrive twice
    // (live + history) but can never be missed. Clients de-duplicate by message id.
    const [backlog, members] = await Promise.all([
      history.range(room, since, since ? 500 : this.o.historyLimit),
      presence.members(room),
    ]);
    conn.send({ type: 'joined', room, members, history: backlog, resumed: Boolean(since) });
    if (!alreadyMember) {
      await this.publish(room, {
        kind: 'presence',
        room,
        userId: conn.userId,
        status: 'online',
        members,
      });
    }
  }

  private async leave(conn: Connection, room: string, explicit: boolean): Promise<void> {
    if (!conn.rooms.delete(room)) return;
    const { broker, presence } = this.o.adapters;
    if (this.registry.leaveRoom(room, conn)) await broker.unsubscribe(roomChannel(room));
    await presence.remove(room, conn.userId, conn.id);
    const members = await presence.members(room);
    // The user may still be in the room from another tab/device.
    if (!members.includes(conn.userId)) {
      await this.publish(room, {
        kind: 'presence',
        room,
        userId: conn.userId,
        status: 'offline',
        members,
      });
    }
    if (explicit) this.o.logger.debug({ connectionId: conn.id, room }, 'left room');
  }

  /**
   * At-least-once from the client (it retries until acked) + server-side de-duplication by
   * clientMsgId = each message is stored and broadcast exactly once.
   */
  private async postMessage(
    conn: Connection,
    room: string,
    text: string,
    clientMsgId: string,
  ): Promise<void> {
    if (!conn.rooms.has(room))
      return this.error(conn, 'NOT_IN_ROOM', `Join ${room} first`, clientMsgId);
    const { dedup, history } = this.o.adapters;
    const dedupKey = `${conn.userId}:${clientMsgId}`;

    const previous = await dedup.putIfAbsent(dedupKey, 'pending', this.o.dedupTtlMs);
    if (previous !== null) {
      conn.send({
        type: 'ack',
        clientMsgId,
        id: previous === 'pending' ? '' : previous,
        duplicate: true,
      });
      return;
    }

    // Stored and broadcast atomically (see HistoryStore.appendAndPublish).
    const message = await history.appendAndPublish(
      room,
      { room, from: conn.userId, text, ts: Date.now(), clientMsgId },
      roomChannel(room),
    );
    await dedup.put(dedupKey, message.id, this.o.dedupTtlMs);
    conn.send({ type: 'ack', clientMsgId, id: message.id, duplicate: false });
  }

  private publish(room: string, envelope: Envelope): Promise<void> {
    return this.o.adapters.broker.publish(roomChannel(room), JSON.stringify(envelope));
  }

  /** Called for every envelope published to a room this node is subscribed to (from ANY node). */
  private deliver(room: string, payload: string): void {
    const envelope = JSON.parse(payload) as Envelope;
    for (const conn of this.registry.inRoom(room)) {
      switch (envelope.kind) {
        case 'message':
          if (conn.send({ type: 'message', message: envelope.message })) {
            this.metrics.deliveryLatency.observe((Date.now() - envelope.message.ts) / 1000);
          }
          break;
        case 'presence': {
          const { kind: _kind, ...presence } = envelope;
          conn.send({ type: 'presence', ...presence });
          break;
        }
        case 'typing':
          if (conn.userId !== envelope.userId)
            conn.send({ type: 'typing', room, userId: envelope.userId });
          break;
      }
    }
  }

  private error(conn: Connection, code: ErrorCode, message: string, ref?: string): void {
    conn.send({ type: 'error', code, message, ...(ref ? { ref } : {}) });
  }

  // ---------------------------------------------------------------------------
  // Graceful shutdown
  // ---------------------------------------------------------------------------

  /**
   * Drain: refuse new upgrades, tell every client "service restart" (1012) so it reconnects
   * immediately - the load balancer sends it to a healthy node - then wait for sockets to close.
   * This is what makes rolling deploys invisible to users.
   */
  async shutdown(timeoutMs = 10_000): Promise<void> {
    this.draining = true;
    clearInterval(this.heartbeat);
    const closed = [...this.registry.all()].map(
      (conn) =>
        new Promise<void>((resolve) => {
          conn.ws.once('close', () => resolve());
          conn.close(CloseCode.SERVICE_RESTART, 'Server restarting');
        }),
    );
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      Promise.all(closed),
      new Promise((resolve) => (timer = setTimeout(resolve, timeoutMs))),
    ]);
    clearTimeout(timer);
    for (const conn of this.registry.all()) conn.ws.terminate();
    this.wss.close();
  }
}
