import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  ColocationDepth,
  Cursor,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  toWireDropShardResult,
  toWireGetResult,
  toWirePutResult,
  toWireRmRangeResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
  toWireCountRangeResult,
  type JsonValue,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneClient, type KeystoneShardClientStub } from "@keystonedb/client";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.js";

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

class LocalCluster {
  readonly rootId = ShardId.parse("root");
  readonly table = TableName.parse("bulk-test");
  readonly shards = new Map<ShardId, { core: KeystoneShardCore; db: Database }>();
  readonly router: KeystoneRouterCore;
  private nextId = 1;

  constructor() {
    const rootHost = createSqliteHost();
    const rootCore = new KeystoneShardCore(this.rootId, rootHost.sql, rootHost.tx);
    rootCore.initRoot(this.table);
    this.shards.set(this.rootId, { core: rootCore, db: rootHost.db });

    const routerHost = createSqliteHost();
    this.router = new KeystoneRouterCore(this.rootId, routerHost.sql, routerHost.tx);
  }

  splitShard(shardId: ShardId): ShardId | null {
    const entry = this.shards.get(shardId);
    if (entry === undefined) return null;
    const rightId = ShardId.parse(`shard-${this.nextId++}`);
    const payload = entry.core.beginSplit(rightId);
    if (payload === null) return null;
    const rightHost = createSqliteHost();
    const rightCore = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    const applied = rightCore.applySplitCopy(payload, this.table);
    expect(applied.applied).toBe(true);
    this.shards.set(rightId, { core: rightCore, db: rightHost.db });
    const notice = entry.core.commitSplit(rightId);
    expect(notice).not.toBeNull();
    if (notice !== null) {
      this.router.applyNotice(notice);
    }
    return rightId;
  }

  createClient(): KeystoneClient {
    return new KeystoneClient({
      rootShardId: this.rootId,
      tableName: this.table,
      router: {
        snapshot: async () => this.router.snapshot().map(toWireRouteEntry),
        resetTable: () => {
          this.router.resetTable();
        },
      },
      getShard: (shardId): KeystoneShardClientStub => {
        const entry = this.shards.get(shardId);
        if (entry === undefined) throw new Error(`Unknown shard ${shardId}`);
        const core = entry.core;
        const ensureRoot = (): void => {
          if (shardId === this.rootId && core.meta().status === "unused") {
            core.initRoot(this.table);
          }
        };
        return {
          put: async (
            key,
            value,
            expected,
            _issuedAt,
            recordOutbox,
            expiresAtMs,
            expectedVersion,
          ) => {
            ensureRoot();
            return toWirePutResult(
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
                  ...(expectedVersion !== undefined
                    ? { expectedVersion: LamportVersion.parse(expectedVersion) }
                    : {}),
                },
              ),
            );
          },
          batchPut: async (entries) => {
            ensureRoot();
            return core
              .batchPut(
                entries.map((e) => ({
                  key: OrderedTerm.parse(e.key),
                  value: EncodedValue.parse(e.value),
                  ...(e.expected !== undefined
                    ? { expected: e.expected === null ? null : EncodedValue.parse(e.expected) }
                    : {}),
                  ...(e.expectedVersion !== undefined
                    ? { expectedVersion: LamportVersion.parse(e.expectedVersion) }
                    : {}),
                  ...(e.recordOutbox !== undefined ? { recordOutbox: e.recordOutbox } : {}),
                  ...(e.expiresAtMs !== undefined ? { expiresAtMs: e.expiresAtMs } : {}),
                })),
              )
              .map(toWirePutResult);
          },
          get: async (key) => {
            ensureRoot();
            return toWireGetResult(core.get(OrderedTerm.parse(key)));
          },
          batchGet: async (keys) => {
            ensureRoot();
            return core.batchGet(keys.map((k) => OrderedTerm.parse(k))).map(toWireGetResult);
          },
          rm: async (key, expected, _issuedAt, recordOutbox, expectedVersion) => {
            ensureRoot();
            return toWireRmResult(
              core.rm(
                OrderedTerm.parse(key),
                expected !== undefined ? EncodedValue.parse(expected) : undefined,
                {
                  ...(recordOutbox !== undefined ? { recordOutbox } : {}),
                  ...(expectedVersion !== undefined
                    ? { expectedVersion: LamportVersion.parse(expectedVersion) }
                    : {}),
                },
              ),
            );
          },
          batchRm: async (entries) => {
            ensureRoot();
            return core
              .batchRm(
                entries.map((e) => ({
                  key: OrderedTerm.parse(e.key),
                  ...(e.expected !== undefined ? { expected: EncodedValue.parse(e.expected) } : {}),
                  ...(e.expectedVersion !== undefined
                    ? { expectedVersion: LamportVersion.parse(e.expectedVersion) }
                    : {}),
                  ...(e.recordOutbox !== undefined ? { recordOutbox: e.recordOutbox } : {}),
                })),
              )
              .map(toWireRmResult);
          },
          rmRange: async (startBound, endBound, limit, _issuedAt, recordOutbox) => {
            ensureRoot();
            return toWireRmRangeResult(
              core.rmRange(
                Cursor.fromBytes(startBound),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
                recordOutbox !== undefined ? { recordOutbox } : undefined,
              ),
            );
          },
          dropShard: async () => toWireDropShardResult(core.dropShard()),
          scanPage: async (cursor, endBound, limit, _issuedAt, traceScanId, direction) => {
            ensureRoot();
            return toWireScanPageResult(
              core.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
                direction,
                traceScanId,
              ),
            );
          },
          countRange: async (cursor, endBound) => {
            ensureRoot();
            return toWireCountRangeResult(
              core.countRange(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
              ),
            );
          },
        };
      },
    });
  }
}

describe("0.5.0 Batch & Bulk Operations (batchGet, batchRm, rmRange, dropTable)", () => {
  test("batchGet, batchRm, rmRange, and dropTable work cleanly across multiple shards with stale caches", async () => {
    const cluster = new LocalCluster();
    const staleClient = cluster.createClient();
    const client = cluster.createClient();

    // Populate 20 keys across two prefixes ("a" and "b").
    const items = Array.from({ length: 20 }, (_, i) => ({
      key: [i < 10 ? "a" : "b", String(i).padStart(2, "0")] as TupleKey,
      // semguard: -typescript/no-as-cast -- intentionally testing runtime omission of undefined properties
      value: { i, extra: undefined } as unknown as JsonValue,
    }));
    await client.batchPut(items);

    // Split into 3 shards while staleClient still only knows root!
    const r1 = cluster.splitShard(cluster.rootId);
    expect(r1).not.toBeNull();
    const r2 = cluster.splitShard(r1!);
    expect(r2).not.toBeNull();
    expect(cluster.router.snapshot().length).toBe(3);

    // staleClient.batchGet chases MOVED across all 3 shards and preserves exact input order + duplicates!
    const got = await staleClient.batchGet([
      ["b", "19"],
      ["a", "00"],
      ["b", "19"],
      ["missing", "x"],
    ]);
    expect(got.map((r) => (r.found ? r.value : null))).toEqual([
      { i: 19 },
      { i: 0 },
      { i: 19 },
      null,
    ]);

    // batchRm with bare keys + CAS mismatch + duplicate key serialization
    const rms = await staleClient.batchRm([
      ["a", "00"],
      ["a", "00"],
      { key: ["a", "01"], options: { expected: { i: 999 } } },
      { key: ["a", "01"], options: { expected: { i: 1 } } },
    ]);
    expect(rms.map((r) => r.deleted)).toEqual([true, false, false, true]);

    // rmRange(["a"]) deletes remaining 8 keys in "a" across shards while preserving all 10 "b" keys!
    const rangeRes = await staleClient.rmRange(["a"]);
    expect(rangeRes).toEqual({ deleted: 8, hasMore: false });
    expect((await client.count(["a"])).count).toBe(0);
    expect((await client.count(["b"])).count).toBe(10);

    // Verify exact kvBytes invariant on every shard after batchRm + rmRange!
    for (const { core, db } of cluster.shards.values()) {
      const actual = db
        .query("SELECT COALESCE(SUM(length(key) + length(value)), 0) AS b FROM keystone_kv")
        .get() as { b: number };
      expect(core.kvBytes()).toBe(actual.b);
    }

    // dropTable wipes all 3 shards, resets router to 1 route, and preserves monotonic version_clock!
    const prevRootClock = cluster.shards.get(cluster.rootId)!.core.versionClock();
    const dropRes = await client.dropTable();
    expect(dropRes).toEqual({ shardsDropped: 3, deletedRows: 10 });
    expect(cluster.router.snapshot().length).toBe(1);
    expect((await client.count([])).count).toBe(0);
    expect(cluster.shards.get(cluster.rootId)!.core.versionClock()).toBeGreaterThanOrEqual(
      prevRootClock,
    );

    // Table can be cleanly reused after dropTable!
    await client.put(["fresh", "1"], { ok: true });
    expect((await client.get(["fresh", "1"])).found).toBe(true);
  });

  test("batchRm flushes version_clock for ABA safety across DO eviction (outbox=off, watch=off)", () => {
    const host1 = createSqliteHost();
    const shardId = ShardId.parse("aba-batch-rm");
    const core1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    core1.initRoot(TableName.parse("aba-tbl"), undefined, ColocationDepth.parse(1));

    const k1 = OrderedTerm.encode(["g1", "1"]);
    const k2 = OrderedTerm.encode(["g1", "2"]);
    core1.put(k1, EncodedValue.encode({ a: 1 }), undefined, { recordWatchLog: false });
    core1.put(k2, EncodedValue.encode({ a: 2 }), undefined, { recordWatchLog: false });

    const res = core1.batchRm([{ key: k1 }, { key: k2 }], { recordWatchLog: false });
    expect(res.every((r) => r.ok && r.deleted)).toBe(true);
    expect(core1.versionClock()).toBe(LamportVersion.parse(4));

    // Simulate DO eviction + reload from same SQLite database.
    const host2 = createSqliteHost(host1.db);
    const core2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    expect(core2.versionClock()).toBe(LamportVersion.parse(4));
  });

  test("fast-check: randomized batchPut, batchGet, batchRm, rmRange, splits match exact oracle", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.record({
              op: fc.constant("batchPut" as const),
              items: fc.array(
                fc.record({
                  p: fc.constantFrom("a", "b", "c"),
                  k: fc.integer({ min: 0, max: 7 }),
                  v: fc.integer({ min: 0, max: 50 }),
                }),
                { minLength: 1, maxLength: 5 },
              ),
            }),
            fc.record({
              op: fc.constant("batchGet" as const),
              keys: fc.array(
                fc.record({
                  p: fc.constantFrom("a", "b", "c"),
                  k: fc.integer({ min: 0, max: 7 }),
                }),
                { minLength: 1, maxLength: 5 },
              ),
            }),
            fc.record({
              op: fc.constant("batchRm" as const),
              keys: fc.array(
                fc.record({
                  p: fc.constantFrom("a", "b", "c"),
                  k: fc.integer({ min: 0, max: 7 }),
                }),
                { minLength: 1, maxLength: 4 },
              ),
            }),
            fc.record({
              op: fc.constant("rmRange" as const),
              p: fc.constantFrom("a", "b", "c"),
            }),
            fc.record({ op: fc.constant("split" as const) }),
          ),
          { minLength: 5, maxLength: 25 },
        ),
        async (ops) => {
          const cluster = new LocalCluster();
          const client = cluster.createClient();
          const oracle = new Map<string, { key: TupleKey; val: number }>();

          for (const step of ops) {
            if (step.op === "batchPut") {
              await client.batchPut(step.items.map((it) => ({ key: [it.p, it.k], value: it.v })));
              for (const it of step.items) {
                oracle.set(`${it.p}:${it.k}`, { key: [it.p, it.k], val: it.v });
              }
            } else if (step.op === "batchGet") {
              const res = await client.batchGet(step.keys.map((k) => [k.p, k.k]));
              for (let i = 0; i < step.keys.length; i += 1) {
                const k = step.keys[i]!;
                const exp = oracle.get(`${k.p}:${k.k}`);
                if (exp === undefined) {
                  expect(res[i]?.found).toBe(false);
                } else {
                  expect(res[i]?.found).toBe(true);
                  expect(res[i]?.value).toBe(exp.val);
                }
              }
            } else if (step.op === "batchRm") {
              const res = await client.batchRm(step.keys.map((k) => [k.p, k.k]));
              for (let i = 0; i < step.keys.length; i += 1) {
                const k = step.keys[i]!;
                const existed = oracle.delete(`${k.p}:${k.k}`);
                expect(res[i]?.deleted).toBe(existed);
              }
            } else if (step.op === "rmRange") {
              let expDeleted = 0;
              for (const [key, entry] of Array.from(oracle.entries())) {
                if (entry.key[0] === step.p) {
                  oracle.delete(key);
                  expDeleted += 1;
                }
              }
              const res = await client.rmRange([step.p]);
              expect(res.deleted).toBe(expDeleted);
              expect(res.hasMore).toBe(false);
            } else {
              for (const shardId of Array.from(cluster.shards.keys())) {
                cluster.splitShard(shardId);
              }
            }
          }

          expect((await client.count([])).count).toBe(oracle.size);
        },
      ),
      { numRuns: 30 },
    );
  });
});
