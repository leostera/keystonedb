import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  KeystoneClient,
  IsolateRouteCache,
  TableRouteCacheRegistry,
  type KeystoneShardClientStub,
} from "@keystonedb/client";
import {
  ShardId,
  TableName,
  Cursor,
  EncodedValue,
  OrderedTerm,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type JsonValue,
  type RouteEntry,
  type SqlValue,
} from "@keystonedb/shared";
import * as fc from "fast-check";
import { KeystoneShardCore } from "../src/shard-core.ts";

function createBunSqliteHost(): { sql: KeystoneSqlStorage; tx: KeystoneTransactionHost } {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((value) =>
        value instanceof ArrayBuffer ? new Uint8Array(value) : value,
      );
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error(`Expected 1 row from ${query}`);
          return first;
        },
      };
    },
  };
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      db.run("BEGIN IMMEDIATE");
      try {
        const result = fn();
        db.run("COMMIT");
        return result;
      } catch (err) {
        db.run("ROLLBACK");
        throw err;
      }
    },
  };
  return { sql, tx };
}

describe("Step 1: TableRouteCacheRegistry bounded LRU", () => {
  test("rejects non-positive or non-integer maxEntries", () => {
    expect(() => new TableRouteCacheRegistry(0)).toThrow(RangeError);
    expect(() => new TableRouteCacheRegistry(-5)).toThrow(RangeError);
    expect(() => new TableRouteCacheRegistry(1.5)).toThrow(RangeError);
    expect(() => new TableRouteCacheRegistry(Number.NaN)).toThrow(RangeError);
  });

  test("evicts least-recently-used tables, promotes on access, and invalidates evicted cache epochs", async () => {
    const registry = new TableRouteCacheRegistry(2);
    const tA = TableName.parse("acct-a");
    const tB = TableName.parse("acct-b");
    const tC = TableName.parse("acct-c");
    const cacheA = registry.getOrCreate(tA, ShardId.parse("root-a"));
    const cacheB = registry.getOrCreate(tB, ShardId.parse("root-b"));

    // Start an in-flight refresh on acct-b; we'll touch acct-a so acct-b becomes LRU and gets evicted.
    let resolveRefresh!: (entries: readonly RouteEntry[]) => void;
    const inflight = cacheB.refresh(
      () =>
        new Promise((resolve) => {
          resolveRefresh = resolve;
        }),
    );

    // Access acct-a so acct-a becomes MRU and acct-b becomes LRU.
    expect(registry.getOrCreate(tA, ShardId.parse("root-a"))).toBe(cacheA);
    expect(registry.size()).toBe(2);

    // Adding acct-c must evict acct-b (and invalidate its in-flight refresh).
    const cacheC = registry.getOrCreate(tC, ShardId.parse("root-c"));
    expect(cacheC).toBeInstanceOf(IsolateRouteCache);
    expect(registry.size()).toBe(2);
    expect(registry.has(tA)).toBe(true);
    expect(registry.has(tB)).toBe(false);
    expect(registry.has(tC)).toBe(true);

    resolveRefresh([
      { splitKey: OrderedTerm.EMPTY, shardId: ShardId.parse("root-b") },
      { splitKey: OrderedTerm.encode(["m"]), shardId: ShardId.parse("right-b") },
    ]);
    expect(await inflight).toBe(false);
    expect(cacheB.isWarmed()).toBe(false);
    expect(cacheB.size()).toBe(1);
  });

  test("remains strictly bounded across 5,000 distinct per-account tables", () => {
    const registry = new TableRouteCacheRegistry(128);
    for (let i = 0; i < 5_000; i++) {
      registry.getOrCreate(TableName.parse(`acct:${i}`), ShardId.parse(`root-${i}`));
      expect(registry.size()).toBeLessThanOrEqual(128);
    }
    expect(registry.size()).toBe(128);
    expect(registry.has(TableName.parse("acct:4999"))).toBe(true);
    expect(registry.has(TableName.parse("acct:0"))).toBe(false);
  });
});

describe("Step 2: Atomic CAS rm(key, condition)", () => {
  test("enforces canonical JSON match, tracks kvBytes, and respects split freeze + MOVED", async () => {
    const shards = new Map<string, KeystoneShardCore>();
    const makeShard = (id: string, isRoot = false): KeystoneShardCore => {
      const host = createBunSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(id), host.sql, host.tx);
      if (isRoot) core.initRoot();
      shards.set(id, core);
      return core;
    };

    const root = makeShard("s0", true);
    const right = makeShard("s1");

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("s0"),
      onRetryDelay: async () => {},
      getShard: (shardId): KeystoneShardClientStub => {
        const core = shards.get(shardId);
        if (core === undefined) throw new Error(`unknown shard ${shardId}`);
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
        };
      },
    });

    // Missing key returns deleted: false, previous: undefined
    expect(await client.rm(["repo", "a"], { expected: { status: "creating" } })).toMatchObject({
      deleted: false,
      previous: undefined,
    });
    expect(await client.rm(["repo", "a"], { ifExists: true })).toMatchObject({
      deleted: false,
      previous: undefined,
    });

    // Insert creating repo, then verify mismatch rejects and keeps kvBytes unchanged
    await client.put(["repo", "a"], { id: "r1", status: "creating" }, { ifAbsent: true });
    await client.put(["repo", "z"], { id: "r2", status: "ready" }, { ifAbsent: true });
    const bytesBefore = root.kvBytes();

    const mismatch = await client.rm(["repo", "a"], { expected: { id: "r1", status: "ready" } });
    expect(mismatch).toMatchObject({
      deleted: false,
      previous: { id: "r1", status: "creating" },
    });
    expect(root.kvBytes()).toBe(bytesBefore);
    expect(await client.get(["repo", "a"])).toMatchObject({
      found: true,
      value: { id: "r1", status: "creating" },
    });

    // Canonical JSON match (reordered keys!) succeeds and decrements kvBytes cleanly
    const matched = await client.rm(["repo", "a"], { expected: { status: "creating", id: "r1" } });
    expect(matched).toMatchObject({
      deleted: true,
      previous: { id: "r1", status: "creating" },
    });
    expect(root.kvBytes()).toBeLessThan(bytesBefore);
    expect(await client.get(["repo", "a"])).toEqual({ found: false, value: undefined });

    // Stored null matches { expected: null } cleanly
    await client.put(["repo", "n"], null);
    expect(await client.rm(["repo", "n"], { expected: false })).toMatchObject({
      deleted: false,
      previous: null,
    });
    expect(await client.rm(["repo", "n"], { expected: null })).toMatchObject({
      deleted: true,
      previous: null,
    });

    // Split freeze blocks CAS rm on right half (>= mid), then MOVED chases to right shard
    const mid = OrderedTerm.encode(["repo", "z"]);
    const payload = root.beginSplit(ShardId.parse("s1"), mid);
    expect(payload).not.toBeNull();
    expect(root.rm(mid, EncodedValue.encode({ id: "r2", status: "ready" }))).toEqual({
      ok: false,
      code: "RETRY",
    });
    expect(right.applySplitCopy(payload!).applied).toBe(true);
    expect(root.commitSplit()).not.toBeNull();

    // Stale client still pointing at s0 chases MOVED to s1 and executes CAS rm cleanly
    expect(
      await client.rm(["repo", "z"], { expected: { id: "other", status: "ready" } }),
    ).toMatchObject({
      deleted: false,
      previous: { id: "r2", status: "ready" },
    });
    expect(
      await client.rm(["repo", "z"], { expected: { status: "ready", id: "r2" } }),
    ).toMatchObject({
      deleted: true,
      previous: { id: "r2", status: "ready" },
    });
    expect(await client.get(["repo", "z"])).toEqual({ found: false, value: undefined });
    expect(right.kvBytes()).toBe(0);
  });

  test("fast-check: randomized put, cas, rm, rm_cas, and splits match exact oracle", () => {
    type Op =
      | { kind: "put"; key: number; val: number }
      | { kind: "rm"; key: number }
      | { kind: "rm_cas"; key: number; expected: number }
      | { kind: "split" };

    const opArb: fc.Arbitrary<Op> = fc.oneof(
      fc.record({
        kind: fc.constant("put" as const),
        key: fc.integer({ min: 0, max: 11 }),
        val: fc.integer({ min: 0, max: 3 }),
      }),
      fc.record({ kind: fc.constant("rm" as const), key: fc.integer({ min: 0, max: 11 }) }),
      fc.record({
        kind: fc.constant("rm_cas" as const),
        key: fc.integer({ min: 0, max: 11 }),
        expected: fc.integer({ min: 0, max: 3 }),
      }),
      fc.constant({ kind: "split" as const }),
    );

    fc.assert(
      fc.property(fc.array(opArb, { minLength: 10, maxLength: 80 }), (ops) => {
        const shards = new Map<string, KeystoneShardCore>();
        const newShard = (id: string, isRoot = false): KeystoneShardCore => {
          const host = createBunSqliteHost();
          const core = new KeystoneShardCore(ShardId.parse(id), host.sql, host.tx);
          if (isRoot) core.initRoot();
          shards.set(id, core);
          return core;
        };
        newShard("s0", true);
        let nextId = 1;
        const oracle = new Map<number, JsonValue>();

        const ownerOf = (term: OrderedTerm): KeystoneShardCore => {
          let cur = shards.get("s0")!;
          for (let hop = 0; hop < 64; hop++) {
            const moved = cur.movedFor(term);
            if (moved === null) return cur;
            cur = shards.get(moved.rightShardId)!;
          }
          throw new Error("excessive hops");
        };

        for (const op of ops) {
          if (op.kind === "put") {
            const term = OrderedTerm.encode([op.key]);
            const res = ownerOf(term).put(term, EncodedValue.encode(op.val));
            expect(res.ok).toBe(true);
            oracle.set(op.key, op.val);
          } else if (op.kind === "rm") {
            const term = OrderedTerm.encode([op.key]);
            const res = ownerOf(term).rm(term);
            expect(res.ok).toBe(true);
            if (res.ok) {
              expect(res.deleted).toBe(oracle.has(op.key));
              oracle.delete(op.key);
            }
          } else if (op.kind === "rm_cas") {
            const term = OrderedTerm.encode([op.key]);
            const res = ownerOf(term).rm(term, EncodedValue.encode(op.expected));
            expect(res.ok).toBe(true);
            if (res.ok) {
              const cur = oracle.get(op.key);
              const shouldDelete = cur !== undefined && cur === op.expected;
              expect(res.deleted).toBe(shouldDelete);
              if (shouldDelete) {
                oracle.delete(op.key);
              }
            }
          } else {
            for (const shard of Array.from(shards.values())) {
              const mid = shard.pickMedianSplitKey();
              if (mid !== null) {
                const rightId = `s${nextId++}`;
                const right = newShard(rightId);
                const payload = shard.beginSplit(ShardId.parse(rightId), mid);
                if (payload !== null) {
                  right.applySplitCopy(payload);
                  shard.commitSplit();
                }
                break;
              }
            }
          }
        }

        for (let k = 0; k < 12; k++) {
          const term = OrderedTerm.encode([k]);
          const got = ownerOf(term).get(term);
          expect(got.ok).toBe(true);
          if (got.ok) {
            const exp = oracle.get(k);
            if (exp === undefined) {
              expect(got.found).toBe(false);
            } else {
              expect(got.found).toBe(true);
              if (got.found) expect(got.value.decode()).toEqual(exp);
            }
          }
        }
      }),
      { numRuns: 50 },
    );
  });
});
