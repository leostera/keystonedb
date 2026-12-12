import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  ColocationDepth,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
} from "@keystonedb/shared";
import { KeystoneShardCore } from "../src/core.js";

function createSqliteHost(existingDb?: Database): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = existingDb ?? new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: unknown[]) {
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
  return { db, sql, tx };
}

describe("Round 9 Bug Hunt: Same-tx Put+Rm Lamport Version Persistence", () => {
  test("R9-2: tx() with put(k) followed by rm(k) persists version_clock across DO eviction (no ABA regression)", () => {
    const host1 = createSqliteHost();
    const shardId = ShardId.parse("r9-tx-put-rm");
    const table = TableName.parse("r9-tx-put-rm-tbl");
    const shard1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    shard1.initRoot(table, undefined, ColocationDepth.parse(2));

    const group = OrderedTerm.encode(["acct", "a1"]);
    const k1 = OrderedTerm.encode(["acct", "a1", "item", "1"]);
    const v1 = EncodedValue.encode({ step: 1 });
    const v2 = EncodedValue.encode({ step: 2 });

    // Seed k1 at v=1.
    const seed = shard1.put(k1, v1);
    expect(seed.ok && seed.swapped).toBe(true);
    if (!seed.ok) throw new Error("expected seed ok");
    const initialVer = seed.version;
    expect(initialVer).toBe(LamportVersion.parse(1));

    // Single tx() that puts k1 (v=2) and then removes k1 (v=3), with outboxEnabled=false!
    // Previously `tx()` only flushed version_clock if the last op was `rm` AND missed the case
    // where an earlier `put` was subsequently deleted within the same tx or left max surviving < clock.
    const txRes = shard1.tx(
      group,
      [],
      [
        { op: "put", key: k1, value: v2 },
        { op: "rm", key: k1 },
      ],
    );
    expect(txRes.ok && txRes.committed).toBe(true);
    if (!txRes.ok || !txRes.committed) throw new Error("expected tx committed");
    expect(txRes.version).toBe(LamportVersion.parse(3));

    // Simulate DO eviction + cold reload from the same SQLite database.
    const host2 = createSqliteHost(host1.db);
    const shard2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    expect(shard2.versionClock()).toBe(LamportVersion.parse(3));

    // Subsequent put must receive version 4 (> 3), never regressing to 1 or 2!
    const afterEvict = shard2.put(k1, v1);
    expect(afterEvict.ok && afterEvict.swapped).toBe(true);
    if (!afterEvict.ok) throw new Error("expected afterEvict ok");
    expect(afterEvict.version).toBe(LamportVersion.parse(4));
  });

  test("R9-2b: tx() with put(k1), put(k2), rm(k2) where k2 got the highest version persists version_clock across eviction", () => {
    const host1 = createSqliteHost();
    const shardId = ShardId.parse("r9-tx-multi-rm");
    const table = TableName.parse("r9-tx-multi-rm-tbl");
    const shard1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    shard1.initRoot(table, undefined, ColocationDepth.parse(2));

    const group = OrderedTerm.encode(["acct", "a2"]);
    const k1 = OrderedTerm.encode(["acct", "a2", "k1"]);
    const k2 = OrderedTerm.encode(["acct", "a2", "k2"]);
    const val = EncodedValue.encode({ x: 1 });

    // k1 survives at v=1, k2 is put at v=2 then removed at v=3!
    const txRes = shard1.tx(
      group,
      [],
      [
        { op: "put", key: k1, value: val },
        { op: "put", key: k2, value: val },
        { op: "rm", key: k2 },
      ],
    );
    expect(txRes.ok && txRes.committed).toBe(true);
    if (!txRes.ok || !txRes.committed) throw new Error("expected tx committed");
    expect(txRes.version).toBe(LamportVersion.parse(3));

    // Cold reload: surviving row k1 only has version=1, so keystone_meta.version_clock MUST be 3!
    const host2 = createSqliteHost(host1.db);
    const shard2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    expect(shard2.versionClock()).toBe(LamportVersion.parse(3));
  });

  test("R9-2c: tx() with rm(k1) followed by put(k2) still keeps 0 keystone_meta writes (k2 survives at max version)", () => {
    const host1 = createSqliteHost();
    const shardId = ShardId.parse("r9-tx-rm-then-put");
    const table = TableName.parse("r9-tx-rm-then-put-tbl");
    const shard1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    shard1.initRoot(table, undefined, ColocationDepth.parse(2));

    const group = OrderedTerm.encode(["acct", "a3"]);
    const k1 = OrderedTerm.encode(["acct", "a3", "k1"]);
    const k2 = OrderedTerm.encode(["acct", "a3", "k2"]);
    const val = EncodedValue.encode({ x: 1 });
    shard1.put(k1, val);

    // k1 is removed at v=2, k2 is put at v=3 (surviving!).
    const txRes = shard1.tx(
      group,
      [],
      [
        { op: "rm", key: k1 },
        { op: "put", key: k2, value: val },
      ],
    );
    expect(txRes.ok && txRes.committed).toBe(true);
    if (!txRes.ok || !txRes.committed) throw new Error("expected tx committed");
    expect(txRes.version).toBe(LamportVersion.parse(3));

    // Cold reload recovers version=3 from surviving k2 in keystone_kv!
    const host2 = createSqliteHost(host1.db);
    const shard2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    expect(shard2.versionClock()).toBe(LamportVersion.parse(3));
  });
});
