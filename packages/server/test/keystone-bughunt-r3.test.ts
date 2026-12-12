import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { KeystoneClient } from "@keystonedb/client";
import {
  EncodedValue,
  KeystoneKeyOutOfRangeError,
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
  type WatchLogEntry,
  type WireBatchPutEntry,
} from "@keystonedb/shared";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

function createSqliteHost(): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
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
  };
  let txDepth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      if (txDepth > 0) return fn();
      txDepth += 1;
      try {
        return db.transaction(fn)();
      } finally {
        txDepth -= 1;
      }
    },
  };
  return { db, sql, tx };
}

describe("KEYSTONE Round 3 bughunt repros (SRS opts + batchPut + TTL split)", () => {
  test("R3-BUG 1: batchPut() emits strictly increasing per-item versions via onCommittedEvent even when outbox is off", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("watch-batch"));

    const emitted: WatchLogEntry[] = [];
    const results = shard.batchPut(
      [
        { key: OrderedTerm.encode(["k", 1]), value: EncodedValue.encode({ n: 1 }) },
        { key: OrderedTerm.encode(["k", 2]), value: EncodedValue.encode({ n: 2 }) },
        { key: OrderedTerm.encode(["k", 3]), value: EncodedValue.encode({ n: 3 }) },
      ],
      {
        recordWatchLog: true,
        onCommittedEvent: (ev) => emitted.push(ev),
      },
    );

    expect(results.every((r, i) => r.ok && r.swapped && r.version === emitted[i]?.version)).toBe(
      true,
    );
    expect(emitted.map((e) => e.version)).toEqual([
      LamportVersion.parse(1),
      LamportVersion.parse(2),
      LamportVersion.parse(3),
    ]);
  });

  test("R3-BUG 2: ackOutbox() flushes buffered version_clock so DO eviction cannot regress Lamport versions", () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const shard = new KeystoneShardCore(shardId, host.sql, host.tx);
    shard.initRoot(TableName.parse("indexed"));
    shard.enableOutbox();

    for (let i = 0; i < 20; i += 1) {
      shard.put(OrderedTerm.encode(["r", i]), EncodedValue.encode({ i }), undefined, {
        recordWatchLog: false,
      });
    }
    expect(shard.versionClock()).toBe(LamportVersion.parse(20));

    const outbox = shard.readOutbox(100);
    expect(outbox).toHaveLength(20);
    expect(shard.ackOutbox(outbox.map((e) => e.seq))).toBe(20);
    expect(shard.outboxCount()).toBe(0);

    // Simulate cold DO eviction & restart on the same SQLite DB.
    const restarted = new KeystoneShardCore(shardId, host.sql, host.tx);
    expect(restarted.versionClock()).toBe(LamportVersion.parse(20));
    const next = restarted.put(
      OrderedTerm.encode(["r", 0]),
      EncodedValue.encode({ i: 999 }),
      undefined,
      { recordWatchLog: false },
    );
    expect(next).toMatchObject({ ok: true, swapped: true, version: LamportVersion.parse(21) });
  });

  test("R3-BUG 3: rolled-back batchPut() transaction invalidates hot-meta caches cleanly", () => {
    const host = createSqliteHost();
    const rightId = ShardId.parse("shard-right");
    const right = new KeystoneShardCore(rightId, host.sql, host.tx);
    right.applySplitCopy({
      lo: OrderedTerm.encode(["m"]),
      hi: null,
      rightShardId: null,
      entries: [{ key: OrderedTerm.encode(["m", 1]), value: EncodedValue.encode({ ok: 1 }) }],
      versionClock: LamportVersion.parse(10),
    });

    const bytesBefore = right.kvBytes();
    const clockBefore = right.versionClock();

    // Item 0 is valid, item 1 is < lo -> throws KeystoneKeyOutOfRangeError and rolls back SQLite tx.
    expect(() =>
      right.batchPut([
        { key: OrderedTerm.encode(["z", 1]), value: EncodedValue.encode({ big: "payload" }) },
        { key: OrderedTerm.encode(["a", 1]), value: EncodedValue.encode({ bad: true }) },
      ]),
    ).toThrow(KeystoneKeyOutOfRangeError);

    expect(right.get(OrderedTerm.encode(["z", 1]))).toEqual({ ok: true, found: false });
    expect(right.kvBytes()).toBe(bytesBefore);
    expect(right.versionClock()).toBe(clockBefore);
  });

  test("R3-BUG 4: shard cold wake resetting RAM stats_seq still supersedes older router telemetry", () => {
    const shardHost = createSqliteHost();
    const routerHost = createSqliteHost();
    const rootId = ShardId.parse("shard-0");
    const shard = new KeystoneShardCore(rootId, shardHost.sql, shardHost.tx);
    shard.initRoot(TableName.parse("stats-wake"));
    const router = new KeystoneRouterCore(rootId, routerHost.sql, routerHost.tx);

    let lastPreWake = shard.nextStatsReport(100, 1, 10_000);
    for (let i = 0; i < 20; i += 1) {
      lastPreWake = shard.nextStatsReport(100 + i, 5, 10_000 + i * 10);
      expect(router.reportStats(lastPreWake)).toBe(true);
    }
    expect(lastPreWake.seq).toBe(StatsSeq.parse(21));

    // Simulate shard DO cold wake (RAM cachedStatsSeq resets to 0) while router stays warm.
    const wokenShard = new KeystoneShardCore(rootId, shardHost.sql, shardHost.tx);
    const postWake = wokenShard.nextStatsReport(9_999, 77, 60_000);
    expect(postWake.seq).toBe(StatsSeq.parse(1));
    expect(router.reportStats(postWake)).toBe(true);
    expect(router.stats().totalLiveBytes).toBe(9_999);

    // Delayed ancient RPC from before eviction (higher seq, older updatedAtMs) MUST be rejected.
    expect(router.reportStats(lastPreWake)).toBe(false);
    expect(router.stats().totalLiveBytes).toBe(9_999);

    // Same-millisecond burst still uses seq tie-breaker cleanly.
    const burst2 = wokenShard.nextStatsReport(10_001, 80, 60_000);
    expect(burst2.seq).toBe(StatsSeq.parse(2));
    expect(router.reportStats(burst2)).toBe(true);
    expect(router.reportStats(postWake)).toBe(false);
  });

  test("R3-BUG 5: KeystoneClient.batchPut() retries preserve pre-resolved TTL and serialize duplicate keys", async () => {
    const leftId = ShardId.parse("shard-left");
    const rightId = ShardId.parse("shard-right");
    const splitKey = OrderedTerm.encode(["k", 0]);

    const seenDeadlines: Array<number | null | undefined> = [];
    const seenOrder: unknown[] = [];

    const client = new KeystoneClient({
      rootShardId: leftId,
      getShard: (sid) => ({
        batchPut: async (entries: readonly WireBatchPutEntry[]) => {
          if (sid === leftId) {
            return entries.map(() =>
              toWirePutResult({ ok: false, code: "MOVED", splitKey, rightShardId: rightId }),
            );
          }
          throw new Error("Unexpected batchPut on right");
        },
        put: async (_key, value, _expected, _issuedAt, _recordOutbox, expiresAtMs) => {
          const decoded = EncodedValue.parse(value).decode();
          if (
            typeof decoded === "object" &&
            decoded !== null &&
            !Array.isArray(decoded) &&
            "seq" in decoded
          ) {
            // Make the first write slower than the second to expose any concurrent race!
            const seqVal = decoded["seq"];
            if (seqVal === 1) {
              await new Promise((r) => setTimeout(r, 25));
            }
            seenOrder.push(seqVal);
          } else {
            seenDeadlines.push(expiresAtMs);
          }
          return toWirePutResult({
            ok: true,
            swapped: true,
            value: EncodedValue.parse(value),
            previous: null,
            ...(expiresAtMs !== undefined && expiresAtMs !== null ? { expiresAtMs } : {}),
          });
        },
        get: async () => {
          throw new Error("unused");
        },
        rm: async () => {
          throw new Error("unused");
        },
        scanPage: async () => {
          throw new Error("unused");
        },
      }),
    });

    const beforeMs = Date.now();
    const res = await client.batchPut([
      { key: ["k", 1], value: { seq: 1 } },
      { key: ["k", 1], value: { seq: 2 } },
      { key: ["k", 2], value: { lease: true }, options: { ttlMs: 5_000 } },
    ]);

    expect(res).toHaveLength(3);
    expect(seenOrder).toEqual([1, 2]);
    expect(seenDeadlines).toHaveLength(1);
    const deadline = seenDeadlines[0];
    expect(typeof deadline).toBe("number");
    if (typeof deadline === "number") {
      expect(deadline).toBeGreaterThanOrEqual(beforeMs + 5_000);
      expect(deadline).toBeLessThanOrEqual(beforeMs + 5_100);
    }
  });

  test("R3-BUG 7: large writes flush keystone_meta.kv_bytes immediately upon crossing 256 KiB delta", () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const shard = new KeystoneShardCore(shardId, host.sql, host.tx);
    shard.initRoot(TableName.parse("large"));

    const bigValue = "x".repeat(300 * 1024);
    shard.put(OrderedTerm.encode(["big", 1]), EncodedValue.encode(bigValue), undefined, {
      recordWatchLog: false,
    });

    // Simulate cold DO eviction after just 1 large write.
    const woken = new KeystoneShardCore(shardId, host.sql, host.tx);
    expect(woken.kvBytes()).toBeGreaterThan(300 * 1024);
  });

  test("R3-BUG 8: reapExpired() during a split excludes frozen >= split.mid keys from nextDeadlineMs", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("ttl-split"));

    // Key "a" stays on left (no TTL); key "z" freezes in [mid, hi) with an expired TTL.
    shard.put(OrderedTerm.encode(["a"]), EncodedValue.encode(1), undefined, { nowMs: 1_000 });
    shard.put(OrderedTerm.encode(["z"]), EncodedValue.encode(2), undefined, {
      nowMs: 1_000,
      expiresAtMs: 1_500,
    });

    const payload = shard.beginSplit(ShardId.parse("shard-1"), OrderedTerm.encode(["m"]));
    expect(payload).not.toBeNull();

    // At now=2_000, key "z" is expired but frozen (>= "m"). nextDeadlineMs MUST be null
    // (NOT 1_500 <= 2_000, which would cause an infinite reapTtl alarm spin loop!).
    const reaped = shard.reapExpired(2_000, 100);
    expect(reaped.reaped).toHaveLength(0);
    expect(reaped.hasMore).toBe(false);
    expect(reaped.nextDeadlineMs).toBeNull();
  });

  test("StatsEpoch still supersedes any older epoch regardless of updatedAtMs", () => {
    const routerHost = createSqliteHost();
    const rootId = ShardId.parse("shard-0");
    const router = new KeystoneRouterCore(rootId, routerHost.sql, routerHost.tx);

    expect(
      router.reportStats({
        shardId: rootId,
        lo: OrderedTerm.EMPTY,
        hi: null,
        status: "active",
        rowCount: 10,
        liveBytes: 1_000,
        rps: 5,
        epoch: StatsEpoch.parse(1),
        seq: StatsSeq.ZERO,
        updatedAtMs: 5_000,
      }),
    ).toBe(true);

    expect(
      router.reportStats({
        shardId: rootId,
        lo: OrderedTerm.EMPTY,
        hi: null,
        status: "active",
        rowCount: 99,
        liveBytes: 9_999,
        rps: 99,
        epoch: StatsEpoch.ZERO,
        seq: StatsSeq.parse(999),
        updatedAtMs: 99_999,
      }),
    ).toBe(false);
  });
});
