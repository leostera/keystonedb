import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  EncodedValue,
  fromWireSplitCopyPayload,
  Jurisdiction,
  OrderedTerm,
  ShardId,
  TableName,
  toWireSplitCopyPayload,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
} from "@keystonedb/shared";
import { KeystoneShardCore } from "../src/core.ts";
import { TableRouteCacheRegistry } from "@keystonedb/client";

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

function cloneDb(src: Database): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const bytes = src.serialize();
  const db = Database.deserialize(bytes);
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

describe("Jurisdiction-safe child shard splits", () => {
  test("KeystoneShardCore persists jurisdiction and propagates it through logical split copy and wire DTOs", () => {
    const eu = Jurisdiction.parse("eu");
    const fedramp = Jurisdiction.parse("fedramp");
    const table = TableName.parse("acct:eu-1");

    const leftHost = createSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("shard-eu-0"), leftHost.sql, leftHost.tx);
    left.initRoot(table, eu);
    expect(left.jurisdiction()).toBe(eu);

    // Jurisdiction is write-once: a subsequent setJurisdiction cannot silently overwrite it.
    left.setJurisdiction(fedramp);
    expect(left.jurisdiction()).toBe(eu);

    for (let i = 0; i < 6; i++) {
      expect(
        left.put(OrderedTerm.encode(["repo", `r-${i}`]), EncodedValue.encode({ i })),
      ).toMatchObject({ ok: true, swapped: true });
    }

    const rightId = ShardId.parse("shard-eu-1");
    const payload = left.beginSplit(rightId);
    expect(payload).not.toBeNull();
    expect(payload!.jurisdiction).toBe(eu);

    // Round-trip through WireSplitCopyPayload (DO RPC boundary).
    const roundTripped = fromWireSplitCopyPayload(toWireSplitCopyPayload(payload!));
    expect(roundTripped.jurisdiction).toBe(eu);

    const rightHost = createSqliteHost();
    const right = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    const applied = right.applySplitCopy(roundTripped, table);
    expect(applied).toMatchObject({ applied: true, matches: true });
    expect(right.jurisdiction()).toBe(eu);

    // Duplicate retry with matching jurisdiction reports matches: true; mismatched jurisdiction reports matches: false.
    expect(right.applySplitCopy(roundTripped, table)).toMatchObject({
      applied: false,
      matches: true,
    });
    expect(right.applySplitCopy({ ...roundTripped, jurisdiction: fedramp }, table)).toMatchObject({
      applied: false,
      matches: false,
    });
    expect(right.applySplitCopy({ ...roundTripped, jurisdiction: null }, table)).toMatchObject({
      applied: false,
      matches: false,
    });

    const notice = left.commitSplit(rightId);
    expect(notice).not.toBeNull();
    expect(left.jurisdiction()).toBe(eu);
    expect(right.jurisdiction()).toBe(eu);

    // Recursive split of the child shard preserves jurisdiction down the B-link tree.
    const grandChildId = ShardId.parse("shard-eu-2");
    const childPayload = right.beginSplit(grandChildId);
    expect(childPayload).not.toBeNull();
    expect(childPayload!.jurisdiction).toBe(eu);
    const grandChildHost = createSqliteHost();
    const grandChild = new KeystoneShardCore(grandChildId, grandChildHost.sql, grandChildHost.tx);
    expect(grandChild.applySplitCopy(childPayload!, table)).toMatchObject({
      applied: true,
      matches: true,
    });
    expect(grandChild.jurisdiction()).toBe(eu);
  });

  test("KeystoneShardCore preserves jurisdiction across verbatim SQLite snapshot settle", () => {
    const fedramp = Jurisdiction.parse("fedramp");
    const table = TableName.parse("acct:gov-1");

    const leftHost = createSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("shard-gov-0"), leftHost.sql, leftHost.tx);
    left.initRoot(table, fedramp);
    for (let i = 0; i < 4; i++) {
      left.put(OrderedTerm.encode(["k", i]), EncodedValue.encode({ i }));
    }

    const rightId = ShardId.parse("shard-gov-1");
    const payload = left.beginSplit(rightId);
    expect(payload).not.toBeNull();

    // Clone SQLite verbatim to model native DO snapshot restore.
    const rightHost = cloneDb(leftHost.db);
    const right = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    expect(right.settleFromSnapshot(payload!.lo, table)).toMatchObject({ settled: true });
    expect(right.jurisdiction()).toBe(fedramp);
  });

  test("TableRouteCacheRegistry isolates same table name across global and jurisdiction-scoped cache keys", () => {
    const registry = new TableRouteCacheRegistry();
    const globalRoot = ShardId.parse("global-root");
    const euRoot = ShardId.parse("eu-root");
    const fedrampRoot = ShardId.parse("fedramp-root");

    const globalCache = registry.getOrCreate(TableName.parse("acct:1"), globalRoot);
    const euCache = registry.getOrCreate(TableName.parse("eu:acct:1"), euRoot);
    const fedrampCache = registry.getOrCreate(TableName.parse("fedramp:acct:1"), fedrampRoot);

    expect(globalCache.lookup(OrderedTerm.encode(["k"]).toCursor()).shardId).toBe(globalRoot);
    expect(euCache.lookup(OrderedTerm.encode(["k"]).toCursor()).shardId).toBe(euRoot);
    expect(fedrampCache.lookup(OrderedTerm.encode(["k"]).toCursor()).shardId).toBe(fedrampRoot);

    euCache.learn(OrderedTerm.encode(["m"]), ShardId.parse("eu-child"));
    expect(euCache.size()).toBe(2);
    expect(globalCache.size()).toBe(1);

    registry.evict(TableName.parse("eu:acct:1"));
    expect(euCache.size()).toBe(1);
    expect(globalCache.size()).toBe(1);
  });
});
