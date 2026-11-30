import type { ChatMessage } from '../protocol/types.js';
import type { Broker, DedupStore, HistoryStore, PresenceStore, ScalingAdapters } from './ports.js';

/**
 * In-memory adapters. One instance can be SHARED by several server nodes in the same
 * process, which is how the integration tests prove cross-node behaviour without Redis.
 */
export class MemoryBroker implements Broker {
  private readonly channels = new Map<string, Set<(payload: string) => void>>();
  private readonly owned = new Map<string, (payload: string) => void>();

  constructor(private readonly shared: Map<string, Set<(payload: string) => void>> = new Map()) {
    this.channels = shared;
  }

  /** A broker handle for another node, connected to the same "bus". */
  fork(): MemoryBroker {
    return new MemoryBroker(this.shared);
  }

  async publish(channel: string, payload: string): Promise<void> {
    // Async delivery, like a real broker.
    for (const handler of this.channels.get(channel) ?? []) queueMicrotask(() => handler(payload));
  }

  async subscribe(channel: string, handler: (payload: string) => void): Promise<void> {
    if (this.owned.has(channel)) return;
    this.owned.set(channel, handler);
    const set = this.channels.get(channel) ?? new Set();
    set.add(handler);
    this.channels.set(channel, set);
  }

  async unsubscribe(channel: string): Promise<void> {
    const handler = this.owned.get(channel);
    if (!handler) return;
    this.owned.delete(channel);
    this.channels.get(channel)?.delete(handler);
  }

  async close(): Promise<void> {
    for (const channel of [...this.owned.keys()]) await this.unsubscribe(channel);
  }
}

export class MemoryHistory implements HistoryStore {
  private readonly rooms = new Map<string, ChatMessage[]>();
  private lastMs = 0;
  private seq = 0;

  constructor(
    private readonly broker: Broker | null = null,
    private readonly maxPerRoom = 1000,
  ) {}

  async appendAndPublish(
    room: string,
    message: Omit<ChatMessage, 'id'>,
    channel: string,
  ): Promise<ChatMessage> {
    // No await between assigning the id and publishing: atomic within the event loop.
    const stored = this.append(room, message);
    void this.broker?.publish(channel, JSON.stringify({ kind: 'message', message: stored }));
    return stored;
  }

  private append(room: string, message: Omit<ChatMessage, 'id'>): ChatMessage {
    const now = Date.now();
    if (now > this.lastMs) {
      this.lastMs = now;
      this.seq = 0;
    } else {
      this.seq++;
    }
    const stored = { ...message, id: `${this.lastMs}-${this.seq}` };
    const list = this.rooms.get(room) ?? [];
    list.push(stored);
    if (list.length > this.maxPerRoom) list.shift();
    this.rooms.set(room, list);
    return stored;
  }

  async range(room: string, afterId: string | undefined, limit: number): Promise<ChatMessage[]> {
    const list = this.rooms.get(room) ?? [];
    if (!afterId) return list.slice(-limit);
    const [ms = 0, seq = 0] = afterId.split('-').map(Number);
    return list
      .filter((m) => {
        const [mms = 0, mseq = 0] = m.id.split('-').map(Number);
        return mms > ms || (mms === ms && mseq > seq);
      })
      .slice(0, limit);
  }
}

export class MemoryPresence implements PresenceStore {
  private readonly rooms = new Map<string, Map<string, number>>();

  async add(room: string, userId: string, connectionId: string, ttlMs: number): Promise<void> {
    const entries = this.rooms.get(room) ?? new Map();
    entries.set(`${userId}|${connectionId}`, Date.now() + ttlMs);
    this.rooms.set(room, entries);
  }

  async remove(room: string, userId: string, connectionId: string): Promise<void> {
    this.rooms.get(room)?.delete(`${userId}|${connectionId}`);
  }

  async members(room: string): Promise<string[]> {
    const now = Date.now();
    const users = new Set<string>();
    for (const [key, expiresAt] of this.rooms.get(room) ?? []) {
      if (expiresAt > now) users.add(key.split('|')[0]!);
    }
    return [...users].sort();
  }
}

export class MemoryDedup implements DedupStore {
  private readonly entries = new Map<string, { value: string; expiresAt: number }>();

  async putIfAbsent(key: string, value: string, ttlMs: number): Promise<string | null> {
    const existing = this.entries.get(key);
    if (existing && existing.expiresAt > Date.now()) return existing.value;
    this.entries.set(key, { value, expiresAt: Date.now() + ttlMs });
    return null;
  }

  async put(key: string, value: string, ttlMs: number): Promise<void> {
    this.entries.set(key, { value, expiresAt: Date.now() + ttlMs });
  }
}

/** Adapters for one node. Pass `shareWith` to simulate another node on the same backing stores. */
export const createMemoryAdapters = (shareWith?: ScalingAdapters & { broker: MemoryBroker }) => {
  const broker = shareWith ? shareWith.broker.fork() : new MemoryBroker();
  const adapters = {
    broker,
    history: shareWith?.history ?? new MemoryHistory(broker),
    presence: shareWith?.presence ?? new MemoryPresence(),
    dedup: shareWith?.dedup ?? new MemoryDedup(),
    close: async () => adapters.broker.close(),
  };
  return adapters;
};
