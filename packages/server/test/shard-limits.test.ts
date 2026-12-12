import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { KeystoneClient } from "@keystonedb/client";
import {
  ShardId,
  TableName,
  KeystoneOverloadedError,
  EncodedValue,
  OrderedTerm,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
} from "@keystonedb/shared";
import { KeystoneShardCore, ShardLoadTracker } from "../src/core.ts";

function createSqliteHost(): { sql: KeystoneSqlStorage; tx: KeystoneTransactionHost } {
  const db = new Database(":memory:");
  let txDepth = 0;
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const rows = db.query(query).all(...bindings) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error(`Expected one row: ${query}`);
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
  return { sql, tx };
}

describe("ShardLoadTracker (RPS window & hot-key splitting)", () => {
  test("measures 1s burst floods immediately without false triggers on small bursts", () => {
    const tracker = new ShardLoadTracker(5, 64);
    const t0 = 10_000;

    // 5 requests in 10ms should look like 5 rps, not 500 rps.
    for (let i = 0; i < 5; i++) {
      tracker.record(t0 + i * 2);
    }
    expect(tracker.rps(t0 + 10)).toBe(5);

    // 300 more requests in the same second crosses the 300 rps split trigger immediately.
    for (let i = 0; i < 300; i++) {
      tracker.record(t0 + 100);
    }
    expect(tracker.rps(t0 + 100)).toBe(305);

    // Steady 200 rps across 5 seconds stays below 300 rps once the earlier spike expires.
    const base = t0 + 10_000;
    for (let sec = 0; sec < 5; sec++) {
      tracker.record(base + sec * 1_000, undefined, 200);
    }
    expect(tracker.rps(base + 4_500)).toBe(200);

    // After 5 quiet seconds, rate drops back to 0.
    expect(tracker.rps(base + 10_000)).toBe(0);
  });

  test("pickHotKeySplitPoint splits skewed hot traffic and isolates a >50% hot key", () => {
    const tracker = new ShardLoadTracker(5, 64);
    const now = 50_000;

    // Traffic spread across k10..k19
    for (let i = 10; i < 20; i++) {
      tracker.record(now, OrderedTerm.encode(["k", i]));
    }
    const splitMid = tracker.pickHotKeySplitPoint(OrderedTerm.EMPTY, null);
    expect(splitMid?.decode()).toEqual(["k", 15]);

    // Single dominant key (>= 50% of traffic) plus one neighbor isolates the hot key on left.
    tracker.resetHotKeys();
    const hot = OrderedTerm.encode(["hot", 0]);
    const cold = OrderedTerm.encode(["hot", 1]);
    for (let i = 0; i < 10; i++) tracker.record(now, hot);
    tracker.record(now, cold);
    const isolated = tracker.pickHotKeySplitPoint(OrderedTerm.EMPTY, null);
    expect(isolated?.equals(cold)).toBe(true);

    // Pure single-key traffic cannot split on hot keys -> returns null.
    tracker.resetHotKeys();
    for (let i = 0; i < 10; i++) tracker.record(now, hot);
    expect(tracker.pickHotKeySplitPoint(OrderedTerm.EMPTY, null)).toBeNull();
  });
});

describe("KeystoneShardCore size tracking, 1GB ceiling, byte-median split, and tableName persistence", () => {
  test("tracks exact kvBytes across put, overwrite, rm, split, and enforces maxBytes ceiling", () => {
    const leftHost = createSqliteHost();
    const rightHost = createSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("shard-left"), leftHost.sql, leftHost.tx);
    const right = new KeystoneShardCore(ShardId.parse("shard-right"), rightHost.sql, rightHost.tx);
    left.initRoot(TableName.parse("repos"));
    expect(left.tableName()).toBe(TableName.parse("repos"));

    const k1 = OrderedTerm.encode(["k", 1]);
    const k2 = OrderedTerm.encode(["k", 2]);
    const k3 = OrderedTerm.encode(["k", 3]);
    const vSmall = EncodedValue.encode("a".repeat(20));
    const vBig = EncodedValue.encode("b".repeat(200));

    expect(left.put(k1, vSmall)).toMatchObject({ ok: true, swapped: true });
    expect(left.put(k2, vSmall)).toMatchObject({ ok: true, swapped: true });
    const expectedAfterTwo = k1.byteLength + vSmall.byteLength + k2.byteLength + vSmall.byteLength;
    expect(left.kvBytes()).toBe(expectedAfterTwo);

    // Growing write that exceeds maxBytes is refused without mutating SQLite.
    const cap = expectedAfterTwo + 50;
    const refused = left.put(k3, vBig, undefined, { maxBytes: cap, retryAfterMs: 750 });
    expect(refused).toEqual({
      ok: false,
      code: "OVERLOADED",
      reason: "SHARD_SIZE_LIMIT",
      retryAfterMs: 750,
    });
    expect(left.get(k3)).toEqual({ ok: true, found: false });
    expect(left.kvBytes()).toBe(expectedAfterTwo);

    // Shrinking overwrite and rm() are still allowed under the cap.
    const vTiny = EncodedValue.encode("x");
    expect(left.put(k2, vTiny, undefined, { maxBytes: cap })).toMatchObject({
      ok: true,
      swapped: true,
    });
    expect(left.kvBytes()).toBe(
      k1.byteLength + vSmall.byteLength + k2.byteLength + vTiny.byteLength,
    );

    // Add k3 under no cap, then split and verify both shards track exact kvBytes & tableName.
    expect(left.put(k3, vBig)).toMatchObject({ ok: true, swapped: true });
    const payload = left.beginSplit(ShardId.parse("shard-right"));
    expect(payload).not.toBeNull();
    // k3 carries >50% of bytes, so byte-median selects k3 (putting k1,k2 left and k3 right).
    expect(payload?.lo.equals(k3)).toBe(true);
    expect(right.applySplitCopy(payload!, "repos").applied).toBe(true);
    expect(left.commitSplit()).not.toBeNull();

    expect(right.tableName()).toBe(TableName.parse("repos"));
    expect(right.kvBytes()).toBe(k3.byteLength + vBig.byteLength);
    expect(left.kvBytes()).toBe(
      k1.byteLength + vSmall.byteLength + k2.byteLength + vTiny.byteLength,
    );

    // Deleting from right drops kvBytes back to 0.
    expect(right.rm(k3)).toMatchObject({ ok: true, deleted: true });
    expect(right.kvBytes()).toBe(0);
  });

  test("pickByteMedianSplitKey handles a giant first row without returning row 0 as mid", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot();
    const k0 = OrderedTerm.encode(["a"]);
    const k1 = OrderedTerm.encode(["b"]);
    const k2 = OrderedTerm.encode(["c"]);
    shard.put(k0, EncodedValue.encode("x".repeat(500)));
    shard.put(k1, EncodedValue.encode("y"));
    shard.put(k2, EncodedValue.encode("z"));

    const mid = shard.pickByteMedianSplitKey();
    expect(mid?.equals(k1)).toBe(true);
  });
});

describe("KeystoneClient overload & runtime backpressure handling", () => {
  test("retries OVERLOADED and runtime overloaded errors then throws KeystoneOverloadedError", async () => {
    let attempts = 0;
    const overloadedClient = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      maxRetries: 2,
      onRetryDelay: async () => {},
      getShard: () => ({
        put: async () => {
          attempts += 1;
          return {
            ok: false,
            code: "OVERLOADED",
            reason: "SHARD_SIZE_LIMIT",
            retryAfterMs: 600,
          };
        },
        get: async () => {
          const err = Object.assign(new Error("DO overloaded"), { overloaded: true });
          throw err;
        },
        rm: async () => ({
          ok: false,
          code: "OVERLOADED",
          reason: "QUEUE_LATENESS",
          retryAfterMs: 500,
        }),
        scanPage: async () => ({
          ok: false,
          code: "OVERLOADED",
          reason: "QUEUE_LATENESS",
          retryAfterMs: 500,
        }),
      }),
    });

    let putErr: unknown;
    try {
      await overloadedClient.put(["k"], { ok: true });
    } catch (err) {
      putErr = err;
    }
    expect(attempts).toBe(3); // initial + 2 retries
    expect(putErr).toBeInstanceOf(KeystoneOverloadedError);
    if (putErr instanceof KeystoneOverloadedError) {
      expect(putErr.reason).toBe("SHARD_SIZE_LIMIT");
      expect(putErr.retryAfterMs).toBe(600);
    }

    let getErr: unknown;
    try {
      await overloadedClient.get(["k"]);
    } catch (err) {
      getErr = err;
    }
    expect(getErr).toBeInstanceOf(KeystoneOverloadedError);
    if (getErr instanceof KeystoneOverloadedError) {
      expect(getErr.reason).toBe("RUNTIME_OVERLOADED");
    }
  });

  test("stale isolate refreshes from router after 2 MOVED hops instead of failing past 64 shards", async () => {
    const totalShards = 260;
    let shardCalls = 0;
    let snapshotCalls = 0;
    let routerRoutes: Array<{ splitKey: Uint8Array; shardId: string }> = [
      { splitKey: OrderedTerm.EMPTY.toBytes(), shardId: "shard-0" },
    ];

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      maxHops: 64,
      routerRefreshAfterMoves: 2,
      router: {
        snapshot: async () => {
          snapshotCalls += 1;
          return routerRoutes;
        },
      },
      getShard: (shardId) => {
        const idx = Number(shardId.replace("shard-", ""));
        return {
          put: async () => ({ ok: false, code: "RETRY" }),
          rm: async () => ({ ok: false, code: "RETRY" }),
          scanPage: async () => ({
            ok: true,
            entries: [],
            nextCursor: null,
            nextShardId: null,
            shardLo: new Uint8Array(0),
            shardHi: null,
          }),
          get: async () => {
            shardCalls += 1;
            if (idx < totalShards - 1) {
              return {
                ok: false,
                code: "MOVED",
                splitKey: OrderedTerm.encode(["k", idx + 1]).toBytes(),
                rightShardId: `shard-${idx + 1}`,
              };
            }
            return {
              ok: true,
              found: true,
              value: EncodedValue.encode({ shard: idx }).toBytes(),
              version: 1,
            };
          },
        };
      },
    });

    // Warm the isolate while only shard-0 exists, then grow the cluster to 260 shards.
    await client.warmFromRouter();
    expect(snapshotCalls).toBe(1);

    routerRoutes = Array.from({ length: totalShards }, (_, i) => ({
      splitKey: i === 0 ? OrderedTerm.EMPTY.toBytes() : OrderedTerm.encode(["k", i]).toBytes(),
      shardId: `shard-${i}`,
    }));

    const got = await client.get(["k", totalShards - 1]);
    expect(got).toMatchObject({ found: true, value: { shard: totalShards - 1 } });
    // Hop 0 (shard-0 MOVED) -> Hop 1 (shard-1 MOVED -> router refresh) -> Hop 2 (shard-259 OK)
    expect(shardCalls).toBe(3);
    expect(snapshotCalls).toBe(2);
  });
});
