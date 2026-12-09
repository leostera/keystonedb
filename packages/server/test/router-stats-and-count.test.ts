import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { KeystoneClient, IsolateRouteCache } from "@keystonedb/client";
import {
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  Cursor,
  EncodedValue,
  OrderedTerm,
  toWireCountRangeResult,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type ShardStatsReport,
  type SqlValue,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

function createSqliteHost(): {
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((binding) =>
        binding instanceof ArrayBuffer ? new Uint8Array(binding) : binding,
      );
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error("Expected 1 row");
          return first;
        },
      };
    },
  };
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const result = fn();
        db.exec("COMMIT");
        return result;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
  return { sql, tx };
}

class MultiShardCountCluster {
  readonly shards = new Map<string, KeystoneShardCore>();
  readonly router: KeystoneRouterCore;
  private nextId = 1;

  constructor() {
    const rootHost = createSqliteHost();
    const root = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
    root.initRoot(TableName.parse("count-table"));
    this.shards.set("shard-0", root);

    const routerHost = createSqliteHost();
    this.router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);
  }

  createClient(cache?: IsolateRouteCache): KeystoneClient {
    const routeCache = cache ?? new IsolateRouteCache(ShardId.parse("shard-0"));
    return new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache: routeCache,
      router: {
        snapshot: async () => this.router.snapshot().map(toWireRouteEntry),
      },
      getShard: (shardId) => {
        const core = this.shards.get(shardId);
        if (core === undefined) throw new Error(`Unknown shard ${shardId}`);
        return {
          put: async (key, value, expected) =>
            toWirePutResult(
              core.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
              ),
            ),
          get: async (key) => toWireGetResult(core.get(OrderedTerm.parse(key))),
          rm: async (key, expected) =>
            toWireRmResult(
              core.rm(
                OrderedTerm.parse(key),
                expected !== undefined ? EncodedValue.parse(expected) : undefined,
              ),
            ),
          scanPage: async (cursor, endBound, limit) =>
            toWireScanPageResult(
              core.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
              ),
            ),
          countRange: async (cursor, endBound) =>
            toWireCountRangeResult(
              core.countRange(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
              ),
            ),
        };
      },
    });
  }

  splitShard(shardId: string): string | null {
    const left = this.shards.get(shardId);
    if (left === undefined) return null;
    const rightId = `shard-${this.nextId++}`;
    const payload = left.beginSplit(ShardId.parse(rightId));
    if (payload === null) return null;

    const rightHost = createSqliteHost();
    const right = new KeystoneShardCore(ShardId.parse(rightId), rightHost.sql, rightHost.tx);
    right.applySplitCopy(payload, "count-table");
    this.shards.set(rightId, right);

    const notice = left.commitSplit(ShardId.parse(rightId));
    if (notice === null) return null;

    const leftStats = left.nextStatsReport(left.kvBytes(), 10, Date.now());
    const rightStats = right.nextStatsReport(right.kvBytes(), 5, Date.now());
    this.router.applyNotice({
      splitKey: notice.splitKey,
      rightShardId: notice.rightShardId,
      leftStats,
      rightStats,
    });
    return rightId;
  }
}

describe("Step 3A: KeystoneRouterCore monotonic shard stats (1-RPC /stats)", () => {
  test("ignores stale/out-of-order reports, preserves monotonic epoch/seq, and aggregates totals", () => {
    const routerHost = createSqliteHost();
    const router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);

    const mid = OrderedTerm.encode(["ns-b"]);
    const s0 = ShardId.parse("shard-0");
    const s1 = ShardId.parse("shard-1");
    const reportEpoch0Seq1: ShardStatsReport = {
      shardId: s0,
      lo: OrderedTerm.EMPTY,
      hi: null,
      status: "active",
      rowCount: 100,
      liveBytes: 10_000,
      rps: 42.5,
      epoch: StatsEpoch.ZERO,
      seq: StatsSeq.parse(1),
      updatedAtMs: 1_000,
    };
    const reportEpoch0Seq2: ShardStatsReport = {
      ...reportEpoch0Seq1,
      rowCount: 120,
      liveBytes: 12_000,
      rps: 50,
      seq: StatsSeq.parse(2),
      updatedAtMs: 2_000,
    };
    const postSplitLeft: ShardStatsReport = {
      shardId: s0,
      lo: OrderedTerm.EMPTY,
      hi: mid,
      status: "active",
      rowCount: 60,
      liveBytes: 6_000,
      rps: 25,
      epoch: StatsEpoch.parse(1),
      seq: StatsSeq.ZERO,
      updatedAtMs: 3_000,
    };
    const postSplitRight: ShardStatsReport = {
      shardId: s1,
      lo: mid,
      hi: null,
      status: "active",
      rowCount: 60,
      liveBytes: 6_000,
      rps: 25,
      epoch: StatsEpoch.ZERO,
      seq: StatsSeq.ZERO,
      updatedAtMs: 3_000,
    };

    // Deliver epoch 0 seq 2 first, then stale seq 1 -> seq 1 must be ignored
    expect(router.reportStats(reportEpoch0Seq2)).toBe(true);
    expect(router.reportStats(reportEpoch0Seq1)).toBe(false);
    expect(router.reportStats(reportEpoch0Seq2)).toBe(false);

    // Apply split notice with left & right stats
    expect(
      router.applyNotice({
        splitKey: mid,
        rightShardId: s1,
        leftStats: postSplitLeft,
        rightStats: postSplitRight,
      }),
    ).toBe(true);

    // Replay stale epoch 0 seq 2 after epoch 1 -> must be rejected!
    expect(router.reportStats(reportEpoch0Seq2)).toBe(false);

    const summary = router.stats();
    expect(summary.rootId).toBe(s0);
    expect(summary.routeCount).toBe(2);
    expect(summary.totalRows).toBe(120);
    expect(summary.totalLiveBytes).toBe(12_000);
    expect(summary.totalRps).toBe(50);
    expect(summary.shards[0]?.shardId).toBe(s0);
    expect(summary.shards[0]?.hi?.equals(mid)).toBe(true);
    expect(summary.shards[0]?.rightShardId).toBe(s1);
    expect(summary.shards[0]?.epoch).toBe(StatsEpoch.parse(1));
    expect(summary.shards[1]?.shardId).toBe(s1);
    expect(summary.shards[1]?.hi).toBeNull();
    expect(summary.shards[1]?.rightShardId).toBeNull();
  });
});

describe("Step 3B: Exact prefix count(prefix) across splits & stale caches", () => {
  test("counts nested prefixes accurately across multi-level splits and stale isolate caches", async () => {
    const cluster = new MultiShardCountCluster();
    const writer = cluster.createClient();
    const staleCache = new IsolateRouteCache(ShardId.parse("shard-0"));
    const staleReader = cluster.createClient(staleCache);

    for (let i = 0; i < 15; i++) {
      const ns = i < 5 ? "ns-a" : i < 10 ? "ns-b" : "ns-c";
      await writer.put(["acct-1", ns, `repo-${String(i).padStart(2, "0")}`], { i });
    }

    expect(await writer.count(["acct-1"])).toEqual({ count: 15 });
    expect(await writer.count(["acct-1", "ns-a"])).toEqual({ count: 5 });
    expect(await writer.count(["acct-1", "ns-b"])).toEqual({ count: 5 });
    expect(await writer.count(["acct-1", "ns-c"])).toEqual({ count: 5 });
    expect(await writer.count(["acct-1", "ns-missing"])).toEqual({ count: 0 });
    expect(await writer.count([])).toEqual({ count: 15 });

    // Split multiple times while staleReader still only knows shard-0
    const r1 = cluster.splitShard("shard-0");
    expect(r1).not.toBeNull();
    const r2 = cluster.splitShard("shard-0");
    expect(r2).not.toBeNull();
    if (r1 !== null) {
      cluster.splitShard(r1);
    }
    expect(cluster.shards.size).toBeGreaterThanOrEqual(4);

    // Delete 2 keys across different shards
    await writer.rm(["acct-1", "ns-a", "repo-02"]);
    await writer.rm(["acct-1", "ns-c", "repo-14"]);

    // Stale reader heals via MOVED + router and gets exact counts
    expect(await staleReader.count(["acct-1"])).toEqual({ count: 13 });
    expect(await staleReader.count(["acct-1", "ns-a"])).toEqual({ count: 4 });
    expect(await staleReader.count(["acct-1", "ns-b"])).toEqual({ count: 5 });
    expect(await staleReader.count(["acct-1", "ns-c"])).toEqual({ count: 4 });
    expect(await staleReader.count([])).toEqual({ count: 13 });

    // Verify router 1-RPC stats knows all shards
    const routerStats = cluster.router.stats();
    expect(routerStats.routeCount).toBe(cluster.shards.size);
    expect(routerStats.totalLiveBytes).toBeGreaterThan(0);
  });

  test("fast-check: randomized put/rm/split/evict/count matches exact oracle for every prefix", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.record({
              op: fc.constant("put" as const),
              ns: fc.constantFrom("a", "b", "c"),
              id: fc.integer({ min: 0, max: 11 }),
              val: fc.integer({ min: 0, max: 5 }),
            }),
            fc.record({
              op: fc.constant("rm" as const),
              ns: fc.constantFrom("a", "b", "c"),
              id: fc.integer({ min: 0, max: 11 }),
            }),
            fc.record({
              op: fc.constant("split" as const),
              pick: fc.integer({ min: 0, max: 7 }),
            }),
            fc.record({
              op: fc.constant("evict" as const),
            }),
          ),
          { minLength: 10, maxLength: 60 },
        ),
        async (ops) => {
          const cluster = new MultiShardCountCluster();
          const client = cluster.createClient();
          const oracle = new Map<string, TupleKey>();

          for (const step of ops) {
            if (step.op === "put") {
              const key: TupleKey = ["t", step.ns, step.id];
              await client.put(key, step.val);
              oracle.set(`${step.ns}:${step.id}`, key);
            } else if (step.op === "rm") {
              const key: TupleKey = ["t", step.ns, step.id];
              await client.rm(key);
              oracle.delete(`${step.ns}:${step.id}`);
            } else if (step.op === "split") {
              const ids = [...cluster.shards.keys()];
              const target = ids[step.pick % ids.length];
              if (target !== undefined) {
                cluster.splitShard(target);
              }
            } else {
              client.cache.evict();
            }
          }

          // Check every prefix matches exact oracle count
          expect((await client.count([])).count).toBe(oracle.size);
          expect((await client.count(["t"])).count).toBe(oracle.size);
          for (const ns of ["a", "b", "c", "missing"]) {
            let expected = 0;
            for (const key of oracle.values()) {
              if (key[1] === ns) expected += 1;
            }
            expect((await client.count(["t", ns])).count).toBe(expected);
          }
        },
      ),
      { numRuns: 30 },
    );
  });
});
