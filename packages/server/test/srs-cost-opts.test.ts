import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { KeystoneClient } from "@keystonedb/client";
import {
  ColocationDepth,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  toWirePutResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
  type WireBatchPutEntry,
} from "@keystonedb/shared";
import { DurabilityShard, KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

interface InstrumentedHost {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
  readonly writes: string[];
  txCount: number;
  resetCounts(): void;
}

const WRITE_RE = /^\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP)\b/i;

function createInstrumentedHost(): InstrumentedHost {
  const db = new Database(":memory:");
  const writes: string[] = [];
  let txDepth = 0;
  const host: InstrumentedHost = {
    db,
    writes,
    txCount: 0,
    resetCounts() {
      writes.length = 0;
      host.txCount = 0;
    },
    sql: {
      exec(query: string, ...bindings: SqlValue[]) {
        if (WRITE_RE.test(query)) {
          writes.push(query.trim().replace(/\s+/g, " "));
        }
        const normalized = bindings.map((v) => (v instanceof ArrayBuffer ? new Uint8Array(v) : v));
        const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) {
              throw new Error(`Expected 1 row from SQLite query: ${query}`);
            }
            return first;
          },
        };
      },
    },
    tx: {
      transactionSync<T>(fn: () => T): T {
        if (txDepth > 0) return fn();
        txDepth += 1;
        host.txCount += 1;
        try {
          return db.transaction(fn)();
        } finally {
          txDepth -= 1;
        }
      },
    },
  };
  return host;
}

describe("SRS cost-to-serve optimizations", () => {
  test("cold read wake performs 0 SQLite writes for ShardCore, RouterCore, and DurabilityShard", () => {
    const shardHost = createInstrumentedHost();
    const shardId = ShardId.parse("shard-0");
    const first = new KeystoneShardCore(shardId, shardHost.sql, shardHost.tx);
    first.initRoot(TableName.parse("users"));
    first.put(OrderedTerm.encode(["u", 1]), EncodedValue.encode({ a: 1 }));
    new DurabilityShard<OrderedTerm>({
      selfId: shardId,
      storage: { sql: shardHost.sql, transactionSync: (fn) => shardHost.tx.transactionSync(fn) },
    });

    // Simulate cold DO eviction + read-only wake on the exact same SQLite DB.
    shardHost.resetCounts();
    const woken = new KeystoneShardCore(shardId, shardHost.sql, shardHost.tx);
    new DurabilityShard<OrderedTerm>({
      selfId: shardId,
      storage: { sql: shardHost.sql, transactionSync: (fn) => shardHost.tx.transactionSync(fn) },
    });
    woken.initRoot(TableName.parse("users"));
    woken.setTableName(TableName.parse("users"));
    const got = woken.get(OrderedTerm.encode(["u", 1]));
    expect(got).toMatchObject({ ok: true, found: true });
    expect(shardHost.writes).toEqual([]);
    expect(shardHost.txCount).toBe(0);

    // Router cold wake also takes 0 SQLite writes.
    const routerHost = createInstrumentedHost();
    new KeystoneRouterCore(shardId, routerHost.sql, routerHost.tx);
    routerHost.resetCounts();
    const wokenRouter = new KeystoneRouterCore(shardId, routerHost.sql, routerHost.tx);
    expect(wokenRouter.snapshot()).toHaveLength(1);
    expect(routerHost.writes).toEqual([]);
    expect(routerHost.txCount).toBe(0);
  });

  test("hot put() with 0 watchers touches only keystone_kv (0 keystone_meta & 0 watch_log writes)", () => {
    const host = createInstrumentedHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("items"));

    // First idle write persists the one-time watch_compacted_through fence.
    shard.put(OrderedTerm.encode(["k", 0]), EncodedValue.encode({ i: 0 }), undefined, {
      recordWatchLog: false,
    });

    // Next 100 idle puts must touch ONLY keystone_kv (1 SQLite write per put, 0 meta, 0 watch_log).
    host.resetCounts();
    for (let i = 1; i <= 100; i += 1) {
      const res = shard.put(OrderedTerm.encode(["k", i]), EncodedValue.encode({ i }), undefined, {
        recordWatchLog: false,
      });
      expect(res).toMatchObject({ ok: true, swapped: true });
    }

    expect(host.writes).toHaveLength(100);
    expect(host.writes.every((q) => q.startsWith("INSERT OR REPLACE INTO keystone_kv"))).toBe(true);
    expect(shard.versionClock()).toBe(LamportVersion.parse(101));
    expect(shard.kvBytes()).toBeGreaterThan(0);

    // Any stale watcher reconnecting after idle writes is guaranteed resync_required (compacted).
    const replayBeforeActive = shard.readWatchLogSince(
      LamportVersion.parse(0),
      OrderedTerm.EMPTY,
      null,
    );
    expect(replayBeforeActive).toEqual({
      compacted: true,
      currentVersion: LamportVersion.parse(101),
    });

    // Activating watch mode flushes the compaction fence once, then subsequent writes replay cleanly.
    shard.markWatchActive();
    const afterActive = shard.versionClock();
    shard.put(OrderedTerm.encode(["k", 101]), EncodedValue.encode({ i: 101 }), undefined, {
      recordWatchLog: true,
    });
    const replay = shard.readWatchLogSince(afterActive, OrderedTerm.EMPTY, null);
    expect(replay.compacted).toBe(false);
    if (!replay.compacted) {
      expect(replay.events).toHaveLength(1);
      expect(replay.events[0]?.key.equals(OrderedTerm.encode(["k", 101]))).toBe(true);
    }
  });

  test("KeystoneShardCore.nextStatsReport() and KeystoneRouterCore.reportStats() perform 0 SQLite writes", () => {
    const shardHost = createInstrumentedHost();
    const routerHost = createInstrumentedHost();
    const rootId = ShardId.parse("shard-0");
    const shard = new KeystoneShardCore(rootId, shardHost.sql, shardHost.tx);
    shard.initRoot(TableName.parse("metrics"));
    shard.put(OrderedTerm.encode(["m", 1]), EncodedValue.encode(42));
    const router = new KeystoneRouterCore(rootId, routerHost.sql, routerHost.tx);

    shardHost.resetCounts();
    routerHost.resetCounts();

    for (let i = 1; i <= 50; i += 1) {
      const report = shard.nextStatsReport(1024 + i, i * 2, 10_000 + i);
      expect(report.seq).toBe(StatsSeq.parse(i));
      expect(router.reportStats(report)).toBe(true);
    }

    // Stale report is rejected in RAM without SQLite writes.
    expect(
      router.reportStats({
        shardId: rootId,
        lo: OrderedTerm.EMPTY,
        hi: null,
        status: "active",
        rowCount: 1,
        liveBytes: 1,
        rps: 1,
        epoch: StatsEpoch.ZERO,
        seq: StatsSeq.parse(10),
        updatedAtMs: 1,
      }),
    ).toBe(false);

    expect(shardHost.writes).toEqual([]);
    expect(shardHost.txCount).toBe(0);
    expect(routerHost.writes).toEqual([]);
    expect(routerHost.txCount).toBe(0);

    const stats = router.stats();
    expect(stats.totalRows).toBe(1);
    expect(stats.totalLiveBytes).toBe(1074);
    expect(stats.totalRps).toBe(100);
    expect(stats.shards[0]?.seq).toBe(StatsSeq.parse(50));
  });

  test("watch_log trims in 64-row batches when cap > 64", () => {
    const host = createInstrumentedHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("watch"));

    for (let i = 0; i < 128; i += 1) {
      shard.put(OrderedTerm.encode(["w", i]), EncodedValue.encode(i), undefined, {
        watchLogMaxRows: 128,
        recordWatchLog: true,
      });
    }

    host.resetCounts();
    // 50 rows over cap (<= 64 slack): 0 DELETE FROM keystone_watch_log statements.
    for (let i = 128; i < 178; i += 1) {
      shard.put(OrderedTerm.encode(["w", i]), EncodedValue.encode(i), undefined, {
        watchLogMaxRows: 128,
        recordWatchLog: true,
      });
    }
    expect(host.writes.filter((q) => q.startsWith("DELETE FROM keystone_watch_log"))).toHaveLength(
      0,
    );

    // Crossing the 64-row slack triggers 1 batch trim back down to 128 rows.
    for (let i = 178; i < 195; i += 1) {
      shard.put(OrderedTerm.encode(["w", i]), EncodedValue.encode(i), undefined, {
        watchLogMaxRows: 128,
        recordWatchLog: true,
      });
    }
    expect(host.writes.filter((q) => q.startsWith("DELETE FROM keystone_watch_log"))).toHaveLength(
      1,
    );
    const remaining = host.db.query("SELECT COUNT(*) AS cnt FROM keystone_watch_log").get() as {
      cnt: number;
    };
    expect(remaining.cnt).toBeLessThanOrEqual(130);
  });

  test("batchPut() commits N keys in 1 SQLite transaction and routes splits cleanly via KeystoneClient", async () => {
    const leftHost = createInstrumentedHost();
    const rightHost = createInstrumentedHost();
    const leftId = ShardId.parse("shard-left");
    const rightId = ShardId.parse("shard-right");
    const left = new KeystoneShardCore(leftId, leftHost.sql, leftHost.tx);
    const right = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    left.initRoot(TableName.parse("batch"));

    // Seed 1 idle write so the one-time compaction fence is set, then verify 50-key batchPut = 1 tx.
    left.put(OrderedTerm.encode(["seed", 0]), EncodedValue.encode(true), undefined, {
      recordWatchLog: false,
    });
    leftHost.resetCounts();

    const batchItems = Array.from({ length: 50 }, (_, i) => ({
      key: OrderedTerm.encode(["item", i]),
      value: EncodedValue.encode({ idx: i }),
    }));
    const coreRes = left.batchPut(batchItems, { recordWatchLog: false });
    expect(coreRes).toHaveLength(50);
    expect(coreRes.every((r) => r.ok && r.swapped)).toBe(true);
    expect(leftHost.txCount).toBe(1);
    expect(leftHost.writes).toHaveLength(50);

    // Split left -> right, leaving client route cache stale on left, then run client.batchPut()!
    const payload = left.beginSplit(rightId);
    expect(payload).not.toBeNull();
    if (payload === null) return;
    right.applySplitCopy(payload);
    left.commitSplit(rightId);

    const shards = new Map<ShardId, KeystoneShardCore>([
      [leftId, left],
      [rightId, right],
    ]);
    const client = new KeystoneClient({
      rootShardId: leftId,
      getShard: (sid) => {
        const core = shards.get(sid);
        if (core === undefined) throw new Error(`Unknown shard ${sid}`);
        return {
          put: async (key, value, expected, _issuedAt, recordOutbox, expiresAtMs) =>
            toWirePutResult(
              core.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
                {
                  ...(recordOutbox !== undefined ? { recordOutbox } : {}),
                  ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
                },
              ),
            ),
          batchPut: async (entries: readonly WireBatchPutEntry[]) =>
            core
              .batchPut(
                entries.map((e) => ({
                  key: OrderedTerm.parse(e.key),
                  value: EncodedValue.parse(e.value),
                  ...(e.expected !== undefined
                    ? {
                        expected: e.expected === null ? null : EncodedValue.parse(e.expected),
                      }
                    : {}),
                  ...(e.recordOutbox !== undefined ? { recordOutbox: e.recordOutbox } : {}),
                  ...(e.expiresAtMs !== undefined ? { expiresAtMs: e.expiresAtMs } : {}),
                })),
              )
              .map(toWirePutResult),
          get: async (key) => {
            throw new Error(`Unexpected get ${key.byteLength}`);
          },
          rm: async () => {
            throw new Error("Unexpected rm");
          },
          scanPage: async () => {
            throw new Error("Unexpected scanPage");
          },
        };
      },
    });

    const clientResults = await client.batchPut([
      { key: ["item", 0], value: { updated: 0 }, options: { ifAbsent: true } },
      { key: ["item", 1], value: { updated: 1 } },
      { key: ["item", 49], value: { updated: 49 } },
      { key: ["item", 99], value: { updated: 99 } },
    ]);
    // item 0 already existed -> ifAbsent returns swapped: false
    expect(clientResults[0]).toMatchObject({ swapped: false });
    expect(clientResults[1]).toMatchObject({ swapped: true, value: { updated: 1 } });
    // items 49 and 99 moved to right shard -> client heals route cache and commits them on right!
    expect(clientResults[2]).toMatchObject({ swapped: true, value: { updated: 49 } });
    expect(clientResults[3]).toMatchObject({ swapped: true, value: { updated: 99 } });

    expect(right.get(OrderedTerm.encode(["item", 99]))).toMatchObject({
      ok: true,
      found: true,
    });
  });

  test("hot colocated tx() with 0 watchers touches only keystone_kv (0 keystone_meta & 0 watch_log writes, 1 tx)", () => {
    const host = createInstrumentedHost();
    const core = new KeystoneShardCore(ShardId.parse("shard-tx"), host.sql, host.tx);
    core.initRoot(TableName.parse("tx_cost"), null, ColocationDepth.parse(2));

    const g = OrderedTerm.encode(["h", "h1"]);
    const kOwner = OrderedTerm.encode(["h", "h1", "owner"]);
    const kCounter = OrderedTerm.encode(["h", "h1", "qlen"]);
    core.put(kOwner, EncodedValue.encode("active"), undefined, { recordWatchLog: false });
    core.put(kCounter, EncodedValue.encode(0), undefined, { recordWatchLog: false });

    // Hot writes #3..#52: 50 consecutive 3-key tx() commits must touch ONLY keystone_kv
    // (0 keystone_meta writes, 0 keystone_watch_log writes, 1 SQLite tx each).
    host.resetCounts();
    for (let i = 0; i < 50; i += 1) {
      const kMsg = OrderedTerm.encode(["h", "h1", "msg", i]);
      const res = core.tx(
        g,
        [
          { kind: "ifExists", key: kOwner },
          { kind: "expected", key: kCounter, expected: EncodedValue.encode(i) },
        ],
        [
          { op: "put", key: kMsg, value: EncodedValue.encode({ i }) },
          { op: "put", key: kCounter, value: EncodedValue.encode(i + 1) },
        ],
        { recordWatchLog: false },
      );
      expect(res.ok && res.committed).toBe(true);
    }

    expect(host.txCount).toBe(50);
    expect(host.writes.every((q) => /INTO keystone_kv\b/i.test(q))).toBe(true);
    expect(host.writes).toHaveLength(100); // 2 put ops * 50 tx()s, 0 meta writes, 0 watch_log writes
  });
});
