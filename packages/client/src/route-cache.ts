// Grow-only, sorted CRDT route cache held in Worker isolate memory.
// Mirrors the isolate cache proved in spec/keystone-router.spock.

import {
  Cursor,
  KEYSTONE_TRACE,
  OrderedTerm,
  type RouteEntry,
  type ShardId,
  type TableName,
} from "@keystonedb/shared";

// Commutative and idempotent: learning entries out of order or after eviction
// always routes any key or cursor `target` to a shard with `shard.lo <= target`.
export class IsolateRouteCache {
  private readonly rootShardId: ShardId;
  private entries: RouteEntry[];
  private warmed = false;
  private epoch = 0;
  private refreshInFlight: Promise<boolean> | null = null;

  constructor(rootShardId: ShardId) {
    this.rootShardId = rootShardId;
    this.entries = [{ splitKey: OrderedTerm.EMPTY, shardId: rootShardId }];
  }

  isWarmed(): boolean {
    return this.warmed;
  }

  markWarmed(): void {
    this.warmed = true;
  }

  // Coalesce concurrent router refreshes across all KeystoneClient instances sharing this isolate
  // cache, and discard stale pre-eviction snapshots if `evict()` ran while the fetch was in flight.
  refresh(fetchRoutes: () => Promise<readonly RouteEntry[]>): Promise<boolean> {
    if (this.refreshInFlight !== null) {
      return this.refreshInFlight;
    }
    const startEpoch = this.epoch;
    const pending = fetchRoutes()
      .then((routes) => {
        if (this.epoch !== startEpoch) {
          return false;
        }
        this.mergeSnapshot(routes);
        this.markWarmed();
        return true;
      })
      .finally(() => {
        if (this.refreshInFlight === pending) {
          this.refreshInFlight = null;
        }
      });
    this.refreshInFlight = pending;
    return pending;
  }

  size(): number {
    return this.entries.length;
  }

  snapshot(): readonly RouteEntry[] {
    return this.entries;
  }

  learn(splitKey: OrderedTerm, shardId: ShardId): boolean {
    let lo = 0;
    let hi = this.entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const entry = this.entries[mid];
      if (entry === undefined) break;
      const cmp = entry.splitKey.compare(splitKey);
      if (cmp === 0) {
        return false; // grow-only: never overwrite an existing split key
      }
      if (cmp < 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    this.entries.splice(lo, 0, { splitKey, shardId });
    KEYSTONE_TRACE.emit("keystone-router", "isolate_learn", {
      splitKey: splitKey.toBytes(),
      rightShardId: shardId,
    });
    return true;
  }

  // Record a MOVED redirect returned by `fromShardId`.
  // Normal splits learn a new splitKey; retired shards redirect their own `splitKey` to
  // `toShardId`, which removes/updates the retired entry so subsequent calls go straight to `L`.
  learnRedirect(fromShardId: ShardId, splitKey: OrderedTerm, toShardId: ShardId): boolean {
    let lo = 0;
    let hi = this.entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const entry = this.entries[mid];
      if (entry === undefined) break;
      const cmp = entry.splitKey.compare(splitKey);
      if (cmp === 0) {
        if (entry.shardId === fromShardId && toShardId !== fromShardId) {
          const prev = mid > 0 ? this.entries[mid - 1] : undefined;
          if (prev !== undefined && prev.shardId === toShardId) {
            this.entries.splice(mid, 1);
          } else {
            this.entries[mid] = { splitKey, shardId: toShardId };
          }
          return true;
        }
        return false;
      }
      if (cmp < 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    this.entries.splice(lo, 0, { splitKey, shardId: toShardId });
    KEYSTONE_TRACE.emit("keystone-router", "isolate_learn", {
      splitKey: splitKey.toBytes(),
      rightShardId: toShardId,
    });
    return true;
  }

  mergeSnapshot(routes: readonly RouteEntry[]): void {
    for (const entry of routes) {
      if (entry.splitKey.isEmpty()) continue;
      this.learn(entry.splitKey, entry.shardId);
    }
  }

  evict(): void {
    this.epoch += 1;
    this.refreshInFlight = null;
    this.entries = [{ splitKey: OrderedTerm.EMPTY, shardId: this.rootShardId }];
    this.warmed = false;
    KEYSTONE_TRACE.emit("keystone-router", "isolate_evict", {});
  }

  // Return the entry with the largest splitKey <= target.
  lookup(target: OrderedTerm | Cursor): RouteEntry {
    let lo = 0;
    let hi = this.entries.length - 1;
    let best: RouteEntry = this.entries[0] ?? {
      splitKey: OrderedTerm.EMPTY,
      shardId: this.rootShardId,
    };
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const entry = this.entries[mid];
      if (entry === undefined) break;
      if (entry.splitKey.lte(target)) {
        best = entry;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return best;
  }

  // Return the entry with the largest splitKey strictly less than `target`
  // (or the rightmost known entry when `target === null`, i.e. +infinity).
  // Used by descending scans so Lehman-Yao right-chase always starts at or left
  // of the shard owning `< target` and never overshoots.
  lookupBefore(target: OrderedTerm | Cursor | null): RouteEntry {
    const rootFallback: RouteEntry = this.entries[0] ?? {
      splitKey: OrderedTerm.EMPTY,
      shardId: this.rootShardId,
    };
    if (target === null) {
      return this.entries[this.entries.length - 1] ?? rootFallback;
    }
    let lo = 0;
    let hi = this.entries.length - 1;
    let best: RouteEntry = rootFallback;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const entry = this.entries[mid];
      if (entry === undefined) break;
      if (entry.splitKey.lt(target)) {
        best = entry;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return best;
  }
}

export const DEFAULT_MAX_ISOLATE_TABLE_CACHES = 2_048;

// Bounded LRU registry of per-table IsolateRouteCache entries so long-lived isolates
// serving thousands of per-account tables never leak memory.
export class TableRouteCacheRegistry {
  private readonly maxEntries: number;
  private readonly caches = new Map<TableName, IsolateRouteCache>();

  constructor(maxEntries: number = DEFAULT_MAX_ISOLATE_TABLE_CACHES) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries <= 0) {
      throw new RangeError(
        `TableRouteCacheRegistry maxEntries must be a positive safe integer, got ${maxEntries}`,
      );
    }
    this.maxEntries = maxEntries;
  }

  getOrCreate(table: TableName, rootShardId: ShardId): IsolateRouteCache {
    const existing = this.caches.get(table);
    if (existing !== undefined) {
      this.caches.delete(table);
      this.caches.set(table, existing);
      return existing;
    }
    while (this.caches.size >= this.maxEntries) {
      const oldestKey = this.caches.keys().next().value;
      if (oldestKey === undefined) break;
      const oldestCache = this.caches.get(oldestKey);
      this.caches.delete(oldestKey);
      oldestCache?.evict();
    }
    const created = new IsolateRouteCache(rootShardId);
    this.caches.set(table, created);
    return created;
  }

  evict(table: TableName): void {
    this.caches.get(table)?.evict();
  }

  has(table: TableName): boolean {
    return this.caches.has(table);
  }

  size(): number {
    return this.caches.size;
  }

  clear(): void {
    for (const cache of this.caches.values()) {
      cache.evict();
    }
    this.caches.clear();
  }
}
