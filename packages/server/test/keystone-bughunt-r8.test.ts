import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  EncodedValue,
  OrderedTerm,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
} from "@keystonedb/shared";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.js";

function createCountingSqliteHost(existingDb?: Database): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
  readonly queries: string[];
  resetQueries(): void;
} {
  const db = existingDb ?? new Database(":memory:");
  const queries: string[] = [];

  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: unknown[]) {
      queries.push(query.trim());
      const stmt = db.query(query);
      const isRead = /^\s*(SELECT|PRAGMA|EXPLAIN)\b/i.test(query);
      if (isRead) {
        const rows = stmt.all(...(bindings as never[])) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) throw new Error(`Expected one row for: ${query}`);
            return first;
          },
        };
      }
      stmt.run(...(bindings as never[]));
      return {
        toArray: () => [],
        one: () => {
          throw new Error("Unexpected .one() on write query");
        },
      };
    },
  };

  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const out = fn();
        db.exec("COMMIT");
        return out;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };

  return {
    db,
    sql,
    tx,
    queries,
    resetQueries() {
      queries.length = 0;
    },
  };
}

describe("Round 8 Bug Hunt: Router Route Self-Healing & TTL Split-Abort Recovery", () => {
  test("R8-BUG 1: KeystoneRouterCore.reportStats self-heals a missing non-root shard route and caches knownRouteShardIds in RAM", () => {
    const host = createCountingSqliteHost();
    const rootId = ShardId.parse("root-shard");
    const router = new KeystoneRouterCore(rootId, host.sql, host.tx);
    const rightId = ShardId.parse("right-shard-dropped-notice");
    const splitKey = OrderedTerm.encode(["m"]);

    // SplitNotice was dropped/delayed: router only knows rootId right now.
    expect(router.snapshot().map((r) => r.shardId)).toEqual([rootId]);

    // Right shard sends periodic reportStats -> router MUST self-heal keystone_routes!
    const accepted = router.reportStats({
      shardId: rightId,
      lo: splitKey,
      hi: null,
      status: "active",
      rowCount: 4,
      liveBytes: 256,
      rps: 1.5,
      epoch: StatsEpoch.parse(1),
      seq: StatsSeq.parse(1),
      updatedAtMs: 1_000,
    });
    expect(accepted).toBe(true);

    const routes = router.snapshot();
    expect(routes.map((r) => r.shardId)).toEqual([rootId, rightId]);
    expect(routes[1]?.splitKey.toHex()).toBe(splitKey.toHex());

    // Steady-state second reportStats from the same shard MUST hit knownRouteShardIds RAM cache
    // and perform ZERO writes to keystone_routes (only keystone_shard_stats!).
    host.resetQueries();
    const accepted2 = router.reportStats({
      shardId: rightId,
      lo: splitKey,
      hi: null,
      status: "active",
      rowCount: 5,
      liveBytes: 320,
      rps: 2.0,
      epoch: StatsEpoch.parse(1),
      seq: StatsSeq.parse(2),
      updatedAtMs: 2_000,
    });
    expect(accepted2).toBe(true);
    const routeWrites = host.queries.filter((q) => /keystone_routes/i.test(q));
    expect(routeWrites).toEqual([]);
  });

  test("R8-BUG 2: reapExpired during splitting skips frozen [mid, hi) rows and abortSplit restores nextTtlDeadlineMs", () => {
    const host = createCountingSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-ttl-abort"), host.sql, host.tx);
    shard.initRoot(TableName.parse("t-ttl-abort"));

    // Left half has a non-TTL key; right half has an expiring TTL key.
    shard.put(OrderedTerm.encode(["a"]), EncodedValue.encode({ side: "left" }), undefined, {
      nowMs: 1_000,
    });
    shard.put(OrderedTerm.encode(["z"]), EncodedValue.encode({ side: "right" }), undefined, {
      nowMs: 1_000,
      expiresAtMs: 5_000,
    });

    const rightId = ShardId.parse("shard-right-fail");
    const splitPayload = shard.beginSplit(rightId, OrderedTerm.encode(["m"]));
    expect(splitPayload).not.toBeNull();

    // While splitting, reapExpired only inspects active left half [lo, mid): returns null nextDeadlineMs!
    const reapWhileSplitting = shard.reapExpired(1_500, 100);
    expect(reapWhileSplitting.reaped).toEqual([]);
    expect(reapWhileSplitting.nextDeadlineMs).toBeNull();

    // Copy fails -> abortSplit restores [mid, hi) as active; nextTtlDeadlineMs() MUST now see 5_000!
    expect(shard.abortSplit(rightId)).toBe(true);
    expect(shard.nextTtlDeadlineMs()).toBe(5_000);
  });
});
