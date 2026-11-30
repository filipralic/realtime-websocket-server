import type { Connection } from './connection.js';

/** Local (this node only) indexes over live connections: by id, by user and by room. */
export class ConnectionRegistry {
  private readonly byId = new Map<string, Connection>();
  private readonly byUser = new Map<string, Set<Connection>>();
  private readonly byRoom = new Map<string, Set<Connection>>();

  get size(): number {
    return this.byId.size;
  }

  get roomCount(): number {
    return this.byRoom.size;
  }

  all(): IterableIterator<Connection> {
    return this.byId.values();
  }

  add(conn: Connection): void {
    this.byId.set(conn.id, conn);
    const set = this.byUser.get(conn.userId) ?? new Set();
    set.add(conn);
    this.byUser.set(conn.userId, set);
  }

  remove(conn: Connection): void {
    this.byId.delete(conn.id);
    const set = this.byUser.get(conn.userId);
    set?.delete(conn);
    if (set?.size === 0) this.byUser.delete(conn.userId);
  }

  countForUser(userId: string): number {
    return this.byUser.get(userId)?.size ?? 0;
  }

  /** Returns true if this is the first local member (caller should subscribe to the room channel). */
  joinRoom(room: string, conn: Connection): boolean {
    const set = this.byRoom.get(room) ?? new Set();
    const first = set.size === 0;
    set.add(conn);
    this.byRoom.set(room, set);
    return first;
  }

  /** Returns true if no local members remain (caller should unsubscribe from the room channel). */
  leaveRoom(room: string, conn: Connection): boolean {
    const set = this.byRoom.get(room);
    if (!set) return false;
    set.delete(conn);
    if (set.size > 0) return false;
    this.byRoom.delete(room);
    return true;
  }

  inRoom(room: string): Iterable<Connection> {
    return this.byRoom.get(room) ?? [];
  }
}
