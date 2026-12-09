import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { KeystoneClient, IsolateRouteCache } from "@keystonedb/client";
import {
  ShardId,
  TableName,
  Cursor,
  KeystoneOverloadedError,
  EncodedValue,
  OrderedTerm,
  ScanCursor,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
  type WireRouteEntry,
} from "@keystonedb/shared";
import {
  Durability,
  type DurableCall,
  DuplicateDurableCallError,
  DuplicateDurablePayloadError,
} from "durability";
import fc from "fast-check";
import { KeystoneShardCore } from "../src/core.ts";

interface RealSizedSqliteHost {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
  readonly durableStorage: DurableObjectStorage;
  readonly durableState: DurableObjectState;
  databaseSize(): number;
  freelistBytes(): number;
  livePageBytes(): number;
}

function createRealSizedSqliteHost(): RealSizedSqliteHost {
  const db = new Database(":memory:");
  let txDepth = 0;
  let alarmTime: number | null = null;

  const pageSize = (): number => {
    const row = db.query("PRAGMA page_size").get() as { page_size: number };
    return row.page_size;
  };
  const pageCount = (): number => {
    const row = db.query("PRAGMA page_count").get() as { page_count: number };
    return row.page_count;
  };
  const freelistCount = (): number => {
    const row = db.query("PRAGMA freelist_count").get() as { freelist_count: number };
    return row.freelist_count;
  };

  const sql: KeystoneSqlStorage = {
    get databaseSize(): number {
      return pageCount() * pageSize();
    },
    exec(query: string, ...bindings: SqlValue[]) {
      if (
        bindings.length === 0 &&
        !/^\s*(SELECT|PRAGMA|WITH)\b/i.test(query) &&
        !/\bRETURNING\b/i.test(query)
      ) {
        db.exec(query);
        return {
          toArray: () => [],
          one: () => {
            throw new Error(`Expected one row for query: ${query}`);
          },
        };
      }
      const rows = db.query(query).all(...bindings) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error(`Expected one row for query: ${query}`);
          return first;
        },
      };
    },
  };

  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      if (txDepth > 0) return fn();
      txDepth += 1;
      db.exec("BEGIN IMMEDIATE");
      try {
        const result = fn();
        db.exec("COMMIT");
        return result;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      } finally {
        txDepth -= 1;
      }
    },
  };

  const durableStorage = {
    sql,
    transactionSync: <T>(fn: () => T) => tx.transactionSync(fn),
    async transaction<T>(fn: (txn: DurableObjectStorage) => Promise<T>): Promise<T> {
      return fn(durableStorage);
    },
    async getAlarm() {
      return alarmTime;
    },
    async setAlarm(time: number | Date) {
      alarmTime = typeof time === "number" ? time : time.getTime();
    },
    async deleteAlarm() {
      alarmTime = null;
    },
  } as unknown as DurableObjectStorage;

  const durableState = {
    storage: durableStorage,
    waitUntil(p: Promise<unknown>) {
      void p.catch(() => undefined);
    },
    blockConcurrencyWhile<T>(fn: () => Promise<T>): Promise<T> {
      return fn();
    },
  } as unknown as DurableObjectState;

  return {
    db,
    sql,
    tx,
    durableStorage,
    durableState,
    databaseSize: () => pageCount() * pageSize(),
    freelistBytes: () => freelistCount() * pageSize(),
    livePageBytes: () => Math.max(0, pageCount() - freelistCount()) * pageSize(),
  };
}

describe("KEYSTONE Round 2 bughunt repros", () => {
  test("R2-BUG 1: SQLite freelist keeps databaseSize at high-water mark after split/rm -> permanent SHARD_SIZE_LIMIT & infinite split loop", () => {
    const leftHost = createRealSizedSqliteHost();
    const rightHost = createRealSizedSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    const right = new KeystoneShardCore(ShardId.parse("shard-R"), rightHost.sql, rightHost.tx);
    left.initRoot(TableName.parse("freelist-test"));

    // Insert 40 rows x 2KB (~80KB) so SQLite allocates ~25+ pages
    const bigVal = EncodedValue.encode("x".repeat(2000));
    for (let i = 0; i < 40; i++) {
      expect(left.put(OrderedTerm.encode(["k", i]), bigVal)).toMatchObject({ ok: true });
    }
    const dbSizeBeforeSplit = leftHost.databaseSize();
    const kvBytesBeforeSplit = left.kvBytes();
    expect(dbSizeBeforeSplit).toBeGreaterThan(kvBytesBeforeSplit);

    // Set maxBytes just above pre-split databaseSize, and split L in half!
    const maxBytes = dbSizeBeforeSplit + 100;
    const payload = left.beginSplit(ShardId.parse("shard-R"))!;
    expect(right.applySplitCopy(payload, "freelist-test").applied).toBe(true);
    expect(left.commitSplit()).not.toBeNull();

    // After split: L's kvBytes dropped ~50%, AND livePageBytes dropped ~50%,
    // BUT SQLite's raw `databaseSize` did NOT shrink at all (freelist holds the deleted pages)!
    expect(left.kvBytes()).toBeLessThan(kvBytesBeforeSplit * 0.6);
    expect(leftHost.databaseSize()).toBe(dbSizeBeforeSplit);
    expect(leftHost.freelistBytes()).toBeGreaterThan(0);

    // Now delete ALL remaining rows from L -> L has 0 rows and 0 kvBytes!
    for (let i = 0; i < 40; i++) {
      const res = left.rm(OrderedTerm.encode(["k", i]));
      if (!res.ok) break;
    }
    expect(left.rowCount()).toBe(0);
    expect(left.kvBytes()).toBe(0);
    // Raw databaseSize is STILL stuck at dbSizeBeforeSplit!
    expect(leftHost.databaseSize()).toBe(dbSizeBeforeSplit);

    // Using left.liveStorageBytes() (what KeystoneShardDO.effectiveBytes() uses) subtracts
    // SQLite freelist pages so a near-empty / empty shard accepts writes cleanly!
    expect(left.liveStorageBytes()).toBeLessThan(dbSizeBeforeSplit);
    const acceptedWithLiveBytes = left.put(
      OrderedTerm.encode(["a"]),
      EncodedValue.encode("y".repeat(200)),
      undefined,
      { maxBytes, currentBytes: left.liveStorageBytes() },
    );
    expect(acceptedWithLiveBytes).toMatchObject({ ok: true, swapped: true });
  });

  test("R2-BUG 2: scheduleSplit with trigger 'size' then 'rps' on same epoch handles DuplicateDurablePayloadError cleanly", async () => {
    const host = createRealSizedSqliteHost();
    const jobs = new Durability({
      context: host.durableState,
      retries: { maxAttempts: 5 },
      handlers: {
        split: async ({
          payload,
        }: DurableCall<{ sourceShardId: string; table: string; trigger: string }>) => {
          return payload.table.length > 0;
        },
      },
    });

    const scheduleSplit = async (table: string, trigger: "size" | "rps") => {
      try {
        await jobs.split({
          id: `split:${table}:0`,
          payload: { sourceShardId: "shard-0", table, trigger },
        });
      } catch (err) {
        if (
          err instanceof DuplicateDurableCallError ||
          err instanceof DuplicateDurablePayloadError
        ) {
          return;
        }
        throw err;
      }
    };

    await scheduleSplit("hot", "size");
    await scheduleSplit("hot", "rps");
  });

  test("R2-BUG 3A: concurrent KeystoneClient instances sharing IsolateRouteCache do NOT coalesce refreshFromRouter()", async () => {
    const sharedCache = new IsolateRouteCache(ShardId.parse("shard-0"));
    let snapshotCalls = 0;
    const resolvers: Array<(routes: WireRouteEntry[]) => void> = [];

    const router = {
      snapshot: () => {
        snapshotCalls += 1;
        return new Promise<WireRouteEntry[]>((resolve) => {
          resolvers.push(resolve);
        });
      },
    };

    const dummyShard = () => ({
      put: async () => ({ ok: true as const, swapped: true, value: null, previous: null }),
      get: async () => ({ ok: true as const, found: false as const }),
      rm: async () => ({ ok: true as const, deleted: false, previous: null }),
      scanPage: async () => ({
        ok: true as const,
        entries: [],
        nextCursor: null,
        nextShardId: null,
        shardLo: new Uint8Array(0),
        shardHi: null,
      }),
    });

    // Two concurrent requests (as created by KeystoneTable) sharing one IsolateRouteCache
    const clientA = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache: sharedCache,
      getShard: dummyShard,
      router,
    });
    const clientB = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache: sharedCache,
      getShard: dummyShard,
      router,
    });

    const pA = clientA.refreshFromRouter();
    const pB = clientB.refreshFromRouter();
    for (const resolve of resolvers) {
      resolve([{ splitKey: OrderedTerm.EMPTY.toBytes(), shardId: "shard-0" }]);
    }
    await Promise.all([pA, pB]);

    // Should have coalesced into 1 router.snapshot() RPC across the shared IsolateRouteCache!
    expect(snapshotCalls).toBe(1);
  });

  test("R2-BUG 3B: cache.evict() mid-flight during refreshFromRouter() resurrects stale pre-eviction routes & marks cache warmed", async () => {
    const cache = new IsolateRouteCache(ShardId.parse("shard-0"));
    let resolveSnapshot!: (routes: WireRouteEntry[]) => void;

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache,
      getShard: () => ({
        put: async () => ({ ok: true as const, swapped: true, value: null, previous: null }),
        get: async () => ({ ok: true as const, found: false as const }),
        rm: async () => ({ ok: true as const, deleted: false, previous: null }),
        scanPage: async () => ({
          ok: true as const,
          entries: [],
          nextCursor: null,
          nextShardId: null,
          shardLo: new Uint8Array(0),
          shardHi: null,
        }),
      }),
      router: {
        snapshot: () =>
          new Promise<WireRouteEntry[]>((resolve) => {
            resolveSnapshot = resolve;
          }),
      },
    });

    const refreshPromise = client.refreshFromRouter();
    // Evict cache while router.snapshot() is in flight!
    cache.evict();
    expect(cache.isWarmed()).toBe(false);
    expect(cache.size()).toBe(1);

    // Pre-eviction snapshot resolves AFTER evict()!
    resolveSnapshot([
      { splitKey: OrderedTerm.EMPTY.toBytes(), shardId: "shard-0" },
      { splitKey: OrderedTerm.encode(["m"]).toBytes(), shardId: "shard-1" },
    ]);
    await refreshPromise;

    // A stale pre-eviction snapshot MUST NOT resurrect routes or mark the evicted cache warmed!
    expect(cache.size()).toBe(1);
    expect(cache.isWarmed()).toBe(false);
  });

  test("R2-BUG 5: KeystoneClient maxHops conflates retries with routing hops -> throws MAX_HOPS_EXCEEDED instead of KeystoneOverloadedError", async () => {
    let calls = 0;
    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      maxHops: 2,
      maxRetries: 5,
      onRetryDelay: async () => {},
      getShard: () => ({
        put: async () => {
          calls += 1;
          return {
            ok: false as const,
            code: "OVERLOADED" as const,
            reason: "SHARD_SIZE_LIMIT" as const,
            retryAfterMs: 500,
          };
        },
        get: async () => ({
          ok: false as const,
          code: "OVERLOADED" as const,
          reason: "QUEUE_LATENESS" as const,
          retryAfterMs: 500,
        }),
        rm: async () => ({
          ok: false as const,
          code: "OVERLOADED" as const,
          reason: "QUEUE_LATENESS" as const,
          retryAfterMs: 500,
        }),
        scanPage: async () => ({
          ok: false as const,
          code: "OVERLOADED" as const,
          reason: "QUEUE_LATENESS" as const,
          retryAfterMs: 500,
        }),
      }),
    });

    let err: unknown;
    try {
      await client.put(["k"], "v");
    } catch (e) {
      err = e;
    }
    // Should retry maxRetries (5) times (6 total calls) and throw KeystoneOverloadedError (429),
    // NOT KeystoneMaxHopsExceededError (500) after only 2 attempts!
    expect(err).toBeInstanceOf(KeystoneOverloadedError);
    expect(calls).toBe(6);
  });

  test("R2-BUG 6: ScanCursor.fromBytes accepts malformed empty end (hasEnd=1, 0 bytes) and inverted start >= end", () => {
    // 1. version=1, startLen=0, hasEnd=1, end bytes = empty (0 bytes)
    const emptyEndBytes = new Uint8Array([1, 0, 0, 0, 0, 1]);
    expect(() => ScanCursor.fromBytes(emptyEndBytes)).toThrow(RangeError);

    // 2. Inverted range: start = [0x50, 0x62, 0x00] ("b"), end = [0x50, 0x61, 0x00] ("a") => start > end
    const invertedBytes = new Uint8Array([1, 0, 0, 0, 3, 0x50, 0x62, 0x00, 1, 0x50, 0x61, 0x00]);
    expect(() => ScanCursor.fromBytes(invertedBytes)).toThrow(RangeError);

    // 3. Equal bounds: start == end
    const equalBytes = new Uint8Array([1, 0, 0, 0, 3, 0x50, 0x61, 0x00, 1, 0x50, 0x61, 0x00]);
    expect(() => ScanCursor.fromBytes(equalBytes)).toThrow(RangeError);

    // 4. ScanCursor.create with start >= end or empty end must also reject
    const cA = Cursor.at(OrderedTerm.encode(["a"]));
    const cB = Cursor.at(OrderedTerm.encode(["b"]));
    expect(() => ScanCursor.create(cB, cA)).toThrow(RangeError);
    expect(() => ScanCursor.create(cA, cA)).toThrow(RangeError);
    expect(() => ScanCursor.create(Cursor.START, Cursor.START)).toThrow(RangeError);
  });

  test("R2-BUG 8: pickByteMedianSplitKey() is off-by-one on equal-size rows (splits 4 rows 1-vs-3 instead of 2-vs-2)", () => {
    const host = createRealSizedSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    core.initRoot();
    const val = EncodedValue.encode("x".repeat(100));
    for (let i = 0; i < 4; i++) {
      core.put(OrderedTerm.encode(["k", i]), val);
    }
    const mid = core.pickByteMedianSplitKey();
    // 4 equal-size rows [k0, k1, k2, k3] should split 50/50 at k2 -> left=[k0, k1], right=[k2, k3]
    expect(mid?.decode()).toEqual(["k", 2]);
  });

  test("fast-check: ScanCursor.fromBytes fuzzing only throws RangeError and every accepted cursor is valid & canonical", () => {
    fc.assert(
      fc.property(fc.uint8Array({ minLength: 0, maxLength: 64 }), (raw) => {
        let parsed: ScanCursor;
        try {
          parsed = ScanCursor.fromBytes(raw);
        } catch (err) {
          expect(err).toBeInstanceOf(RangeError);
          return;
        }
        // Every accepted ScanCursor must have valid bounds and exact byte round-trip
        if (parsed.end !== null) {
          expect(parsed.end.isStart()).toBe(false);
          expect(parsed.start.lt(parsed.end)).toBe(true);
        }
        expect(parsed.toBytes()).toEqual(raw);
      }),
      { numRuns: 500 },
    );
  });
});
