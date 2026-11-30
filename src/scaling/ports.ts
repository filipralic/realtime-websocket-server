import type { ChatMessage } from '../protocol/types.js';

/**
 * The seams that make horizontal scaling possible. Each node keeps only its OWN sockets in
 * memory; everything that must be shared between nodes goes through these interfaces.
 * Redis implementations are used in production, in-memory ones for a single node and tests.
 */

/** Cross-node fan-out (Redis pub/sub). Every subscribed node receives every publish. */
export interface Broker {
  publish(channel: string, payload: string): Promise<void>;
  subscribe(channel: string, handler: (payload: string) => void): Promise<void>;
  unsubscribe(channel: string): Promise<void>;
  close(): Promise<void>;
}

/** Durable, ordered per-room log (Redis Streams). Lets reconnecting clients catch up. */
export interface HistoryStore {
  append(room: string, message: Omit<ChatMessage, 'id'>): Promise<ChatMessage>;
  /** Messages with id > afterId (oldest first), or the latest `limit` if afterId is omitted. */
  range(room: string, afterId: string | undefined, limit: number): Promise<ChatMessage[]>;
}

/** Who is online in a room, across ALL nodes. Entries expire so crashed nodes don't leave ghosts. */
export interface PresenceStore {
  add(room: string, userId: string, connectionId: string, ttlMs: number): Promise<void>;
  remove(room: string, userId: string, connectionId: string): Promise<void>;
  members(room: string): Promise<string[]>;
}

/** Idempotency for client retries: remembers clientMsgId -> message id for a while. */
export interface DedupStore {
  /** Returns the previously stored value if the key exists, otherwise stores `value` and returns null. */
  putIfAbsent(key: string, value: string, ttlMs: number): Promise<string | null>;
  put(key: string, value: string, ttlMs: number): Promise<void>;
}

export interface ScalingAdapters {
  broker: Broker;
  history: HistoryStore;
  presence: PresenceStore;
  dedup: DedupStore;
  close(): Promise<void>;
}
