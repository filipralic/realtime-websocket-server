import { Redis } from 'ioredis';
import type { ChatMessage } from '../protocol/types.js';
import type { Broker, DedupStore, HistoryStore, PresenceStore, ScalingAdapters } from './ports.js';

/**
 * Redis pub/sub broker. A subscribed connection can't run other commands, so we use one
 * connection for publishing and a dedicated one for subscriptions.
 */
export class RedisBroker implements Broker {
  private readonly handlers = new Map<string, (payload: string) => void>();

  constructor(
    private readonly pub: Redis,
    private readonly sub: Redis,
  ) {
    this.sub.on('message', (channel: string, payload: string) =>
      this.handlers.get(channel)?.(payload),
    );
  }

  async publish(channel: string, payload: string): Promise<void> {
    await this.pub.publish(channel, payload);
  }

  async subscribe(channel: string, handler: (payload: string) => void): Promise<void> {
    if (this.handlers.has(channel)) return;
    this.handlers.set(channel, handler);
    await this.sub.subscribe(channel);
  }

  async unsubscribe(channel: string): Promise<void> {
    if (!this.handlers.delete(channel)) return;
    await this.sub.unsubscribe(channel);
  }

  async close(): Promise<void> {
    this.handlers.clear();
    this.sub.disconnect();
  }
}

/**
 * Per-room history in a Redis Stream. XADD assigns strictly increasing "<ms>-<seq>" ids,
 * which double as resume cursors; MAXLEN ~ caps memory per room.
 */
/**
 * XADD + PUBLISH in one Lua script. Redis runs scripts one at a time, so across ALL nodes the
 * publish order equals the stream-id order. The envelope is built by string concatenation
 * (not cjson) so numbers and text round-trip byte-for-byte.
 */
const APPEND_AND_PUBLISH = `
local id = redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[1], '*', 'data', ARGV[2])
redis.call('PUBLISH', ARGV[3], '{"kind":"message","message":{"id":"' .. id .. '",' .. string.sub(ARGV[2], 2) .. '}')
return id
`;

type RedisWithScripts = Redis & {
  appendAndPublish(key: string, maxLen: string, data: string, channel: string): Promise<string>;
};

export class RedisHistory implements HistoryStore {
  private readonly redis: RedisWithScripts;

  constructor(
    redis: Redis,
    private readonly maxPerRoom = 1000,
  ) {
    redis.defineCommand('appendAndPublish', { numberOfKeys: 1, lua: APPEND_AND_PUBLISH });
    this.redis = redis as RedisWithScripts;
  }

  private key(room: string) {
    return `history:${room}`;
  }

  async appendAndPublish(
    room: string,
    message: Omit<ChatMessage, 'id'>,
    channel: string,
  ): Promise<ChatMessage> {
    const id = await this.redis.appendAndPublish(
      this.key(room),
      String(this.maxPerRoom),
      JSON.stringify(message),
      channel,
    );
    return { ...message, id };
  }

  async range(room: string, afterId: string | undefined, limit: number): Promise<ChatMessage[]> {
    const entries = afterId
      ? await this.redis.xrange(this.key(room), `(${afterId}`, '+', 'COUNT', limit)
      : (await this.redis.xrevrange(this.key(room), '+', '-', 'COUNT', limit)).reverse();
    return entries.map(([id, fields]) => ({
      ...(JSON.parse(fields[1]!) as Omit<ChatMessage, 'id'>),
      id,
    }));
  }
}

/**
 * Presence as a sorted set per room: member "<userId>|<connectionId>", score = expiry time.
 * Nodes refresh their entries periodically, so a crashed node's users disappear within one TTL.
 */
export class RedisPresence implements PresenceStore {
  constructor(private readonly redis: Redis) {}

  private key(room: string) {
    return `presence:${room}`;
  }

  async add(room: string, userId: string, connectionId: string, ttlMs: number): Promise<void> {
    await this.redis.zadd(this.key(room), Date.now() + ttlMs, `${userId}|${connectionId}`);
  }

  async remove(room: string, userId: string, connectionId: string): Promise<void> {
    await this.redis.zrem(this.key(room), `${userId}|${connectionId}`);
  }

  async members(room: string): Promise<string[]> {
    const key = this.key(room);
    const [, live] = (await this.redis
      .multi()
      .zremrangebyscore(key, '-inf', Date.now())
      .zrange(key, 0, -1)
      .exec())!;
    const users = new Set((live![1] as string[]).map((m) => m.split('|')[0]!));
    return [...users].sort();
  }
}

export class RedisDedup implements DedupStore {
  constructor(private readonly redis: Redis) {}

  async putIfAbsent(key: string, value: string, ttlMs: number): Promise<string | null> {
    // SET ... NX GET: atomically set if absent, returning the previous value (Redis >= 7).
    return this.redis.set(`dedup:${key}`, value, 'PX', ttlMs, 'NX', 'GET');
  }

  async put(key: string, value: string, ttlMs: number): Promise<void> {
    await this.redis.set(`dedup:${key}`, value, 'PX', ttlMs);
  }
}

export const createRedisAdapters = (url: string): ScalingAdapters & { redis: Redis } => {
  const redis = new Redis(url, { maxRetriesPerRequest: 2 });
  const sub = new Redis(url);
  return {
    redis,
    broker: new RedisBroker(redis, sub),
    history: new RedisHistory(redis),
    presence: new RedisPresence(redis),
    dedup: new RedisDedup(redis),
    close: async () => {
      sub.disconnect();
      await redis.quit().catch(() => undefined);
    },
  };
};
