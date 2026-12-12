import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { KeystoneClient, IsolateRouteCache } from "@keystonedb/client";
import {
  ShardId,
  Cursor,
  KeystoneMaxHopsExceededError,
  EncodedValue,
  OrderedTerm,
  ScanCursor,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type JsonValue,
  type SplitCopyPayload,
  type SplitNotice,
  type SqlValue,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

function createBunSqliteHost(): { sql: KeystoneSqlStorage; tx: KeystoneTransactionHost } {
  const db = new Database(":memory:");
  let txDepth = 0;

  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const stmt = db.query(query);
      const rows = stmt.all(...bindings) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) {
            throw new Error(`Expected one row for query: ${query}`);
          }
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

class SimulatedKeystoneCluster {
  readonly shards = new Map<string, KeystoneShardCore>();
  readonly router: KeystoneRouterCore;
  readonly copyWire = new Map<string, SplitCopyPayload>();
  readonly notices: SplitNotice[] = [];
  readonly published = new Set<string>(["shard-0"]);
  private nextShardNum = 1;

  constructor() {
    const rootHost = createBunSqliteHost();
    const root = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
    root.initRoot();
    this.shards.set("shard-0", root);

    const routerHost = createBunSqliteHost();
    this.router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);
  }

  allocateShard(): string {
    const id = `shard-${this.nextShardNum++}`;
    const host = createBunSqliteHost();
    this.shards.set(id, new KeystoneShardCore(ShardId.parse(id), host.sql, host.tx));
    return id;
  }

  makeClient(cache?: IsolateRouteCache): KeystoneClient {
    return new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      ...(cache !== undefined ? { cache } : {}),
      getShard: (shardId) => {
        const shard = this.shards.get(shardId);
        if (shard === undefined) throw new Error(`Unknown shard ${shardId}`);
        return {
          put: async (key, value, expected) =>
            toWirePutResult(
              shard.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
              ),
            ),
          get: async (key) => toWireGetResult(shard.get(OrderedTerm.parse(key))),
          rm: async (key) => toWireRmResult(shard.rm(OrderedTerm.parse(key))),
          scanPage: async (cursor, endBound, limit) =>
            toWireScanPageResult(
              shard.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
              ),
            ),
        };
      },
      router: {
        snapshot: async () => this.router.snapshot().map(toWireRouteEntry),
      },
      onRetryDelay: async () => {},
    });
  }

  beginSplit(
    shardId: string,
    explicitMid?: OrderedTerm,
  ): { rightShardId: string; payload: SplitCopyPayload } | null {
    const shard = this.shards.get(shardId);
    if (shard === undefined) return null;
    const rightShardId = this.allocateShard();
    const payload = shard.beginSplit(ShardId.parse(rightShardId), explicitMid);
    if (payload === null) return null;
    this.copyWire.set(rightShardId, payload);
    return { rightShardId, payload };
  }

  deliverCopy(rightShardId: string): boolean {
    const payload = this.copyWire.get(rightShardId);
    const shard = this.shards.get(rightShardId);
    if (payload === undefined || shard === undefined) return false;
    return shard.applySplitCopy(payload).applied;
  }

  commitSplit(shardId: string): SplitNotice | null {
    const shard = this.shards.get(shardId);
    if (shard === undefined) return null;
    const notice = shard.commitSplit();
    if (notice !== null) {
      this.published.add(notice.rightShardId);
      this.notices.push(notice);
    }
    return notice;
  }

  abortSplit(shardId: string): boolean {
    const shard = this.shards.get(shardId);
    if (shard === undefined) return false;
    return shard.abortSplit();
  }
}

describe("KEYSTONE deterministic fault-injection simulation", () => {
  test("put, CAS (ifAbsent & expected including null and reordered JSON keys), get, rm, split freeze, and late copy", async () => {
    const cluster = new SimulatedKeystoneCluster();
    const root = cluster.shards.get("shard-0")!;
    const client = cluster.makeClient();

    const kA = OrderedTerm.encode(["acc1", "a"]);
    const kB = OrderedTerm.encode(["acc1", "b"]);
    const kC = OrderedTerm.encode(["acc1", "c"]);
    const kD = OrderedTerm.encode(["acc1", "d"]);

    // get(key) returns GetResult { found: false, value: undefined } on absent key
    expect(await client.get(["acc1", "missing"])).toEqual({ found: false, value: undefined });

    // Storing null is distinct from absence and supports CAS on expected: null
    expect(await client.put(["acc1", "null-key"], null, { ifAbsent: true })).toMatchObject({
      swapped: true,
      value: null,
      previous: undefined,
    });
    expect(await client.get(["acc1", "null-key"])).toMatchObject({ found: true, value: null });
    expect(await client.put(["acc1", "null-key"], "x", { ifAbsent: true })).toMatchObject({
      swapped: false,
      value: null,
      previous: null,
    });
    expect(await client.put(["acc1", "null-key"], "x", { expected: null })).toMatchObject({
      swapped: true,
      value: "x",
      previous: null,
    });
    expect(await client.rm(["acc1", "null-key"])).toMatchObject({ deleted: true, previous: "x" });

    // put(k, v, { ifAbsent: true }) inserts only if absent; second call fails CAS
    expect(await client.put(["acc1", "b"], { a: 1, b: "v1" }, { ifAbsent: true })).toMatchObject({
      swapped: true,
      value: { a: 1, b: "v1" },
      previous: undefined,
    });
    const casMiss = await client.put(["acc1", "b"], { a: 2 }, { ifAbsent: true });
    expect(casMiss).toMatchObject({
      swapped: false,
      value: { a: 1, b: "v1" },
      previous: { a: 1, b: "v1" },
    });

    // CAS matches canonical JSON regardless of object key order and rejects mismatches
    const wrongCas = await client.put(["acc1", "b"], { a: 3 }, { expected: { a: 1, b: "wrong" } });
    expect(wrongCas.swapped).toBe(false);
    expect(wrongCas.value).toEqual({ a: 1, b: "v1" });
    const goodCas = await client.put(
      ["acc1", "b"],
      { a: 1, b: "v2" },
      { expected: { b: "v1", a: 1 } },
    );
    expect(goodCas).toMatchObject({
      swapped: true,
      value: { a: 1, b: "v2" },
      previous: { a: 1, b: "v1" },
    });
    expect(await client.get(["acc1", "b"])).toMatchObject({
      found: true,
      value: { a: 1, b: "v2" },
    });

    // Unconditional put overwrites directly
    await client.put(["acc1", "c"], "c1");
    await client.put(["acc1", "c"], "c2");
    expect(await client.get(["acc1", "c"])).toMatchObject({ found: true, value: "c2" });

    // Begin split at kC: right half freezes, left half stays writable
    const started = cluster.beginSplit(ShardId.parse("shard-0"), kC);
    expect(started).not.toBeNull();
    const rightId = started!.rightShardId;
    expect(root.put(kD, EncodedValue.encode("d1"))).toEqual({ ok: false, code: "RETRY" });
    expect(root.rm(kC)).toEqual({ ok: false, code: "RETRY" });
    expect(root.put(kA, EncodedValue.encode("a1"))).toMatchObject({ ok: true, swapped: true });

    // Deliver copy + cutover
    expect(cluster.deliverCopy(rightId)).toBe(true);
    expect(cluster.commitSplit(ShardId.parse("shard-0"))).not.toBeNull();

    // Mutate and delete on R after cutover
    const rightShard = cluster.shards.get(rightId)!;
    expect(rightShard.put(kD, EncodedValue.encode("d-live"))).toMatchObject({
      ok: true,
      swapped: true,
    });
    expect(rightShard.rm(kC)).toMatchObject({ ok: true, deleted: true });

    // Fault: deliver a LATE duplicate split_copy to R — MUST NOT resurrect kC or overwrite kD!
    expect(cluster.deliverCopy(rightId)).toBe(false);
    expect(rightShard.get(kC)).toEqual({ ok: true, found: false });
    const gotD = rightShard.get(kD);
    expect(gotD.ok && gotD.found ? gotD.value.decode() : null).toBe("d-live");
    const gotA = root.get(kA);
    expect(gotA.ok && gotA.found ? gotA.value.decode() : null).toBe("a1");
    const gotB = root.get(kB);
    expect(gotB.ok && gotB.found ? gotB.value.decode() : null).toEqual({ a: 1, b: "v2" });
  });

  test("scan throws KeystoneMaxHopsExceededError on MOVED redirect loop instead of returning a stalled cursor", async () => {
    const loopClient = new KeystoneClient({
      rootShardId: ShardId.parse("shard-a"),
      maxHops: 4,
      getShard: () => ({
        put: async () => ({ ok: false, code: "RETRY" }),
        get: async () => ({
          ok: false,
          code: "MOVED",
          splitKey: OrderedTerm.encode(["k"]).toBytes(),
          rightShardId: "shard-a",
        }),
        rm: async () => ({ ok: false, code: "RETRY" }),
        scanPage: async () => ({
          ok: false,
          code: "MOVED",
          splitKey: OrderedTerm.encode(["k"]).toBytes(),
          rightShardId: "shard-a",
        }),
      }),
    });

    let caught: unknown;
    try {
      await loopClient.scan(["k"]);
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(KeystoneMaxHopsExceededError);
  });

  test("aborted split unfreezes writes and deletes cleanly", () => {
    const cluster = new SimulatedKeystoneCluster();
    const root = cluster.shards.get("shard-0")!;
    const v1 = EncodedValue.encode("v1");
    const kA = OrderedTerm.encode(["acc1", "a"]);
    const kC = OrderedTerm.encode(["acc1", "c"]);
    const kD = OrderedTerm.encode(["acc1", "d"]);

    root.put(kA, v1);
    root.put(kC, v1);

    const started = cluster.beginSplit(ShardId.parse("shard-0"), kC);
    expect(started).not.toBeNull();
    expect(root.put(kD, v1)).toEqual({ ok: false, code: "RETRY" });

    expect(cluster.deliverCopy(started!.rightShardId)).toBe(true);
    expect(cluster.abortSplit(ShardId.parse("shard-0"))).toBe(true);

    expect(root.put(kD, v1)).toMatchObject({ ok: true, swapped: true });
    expect(root.rm(kC)).toMatchObject({ ok: true, deleted: true });
    expect(root.get(kC)).toEqual({ ok: true, found: false });
  });

  test("out-of-order router notices, evicted isolates, CAS, rm, and paginated scans across splits match oracle", async () => {
    const cluster = new SimulatedKeystoneCluster();
    const oracle = new Map<string, JsonValue>();

    const names = Array.from({ length: 40 }, (_, i) => `repo-${String(i).padStart(3, "0")}`);
    const client = cluster.makeClient();

    for (let i = 0; i < names.length; i++) {
      const name = names[i]!;
      const key: TupleKey = ["acc-1", "ns-1", name];
      const val: JsonValue = { id: i, name };
      const res = await client.put(key, val, { ifAbsent: true });
      expect(res.swapped).toBe(true);
      oracle.set(name, val);

      if ((i + 1) % 5 === 0) {
        let bestId: string | null = null;
        let bestCount = 0;
        for (const id of cluster.published) {
          const shard = cluster.shards.get(id)!;
          if (shard.meta().status === "active" && shard.rowCount() > bestCount) {
            bestCount = shard.rowCount();
            bestId = id;
          }
        }
        if (bestId !== null && bestCount >= 2) {
          const started = cluster.beginSplit(ShardId.parse(bestId));
          if (started !== null) {
            cluster.deliverCopy(started.rightShardId);
            cluster.commitSplit(ShardId.parse(bestId));
          }
        }
      }
    }

    // Delete every 4th key and CAS-update every 3rd remaining key
    for (let i = 0; i < names.length; i++) {
      const name = names[i]!;
      const key: TupleKey = ["acc-1", "ns-1", name];
      if (i % 4 === 0) {
        const removed = await client.rm(key);
        expect(removed.deleted).toBe(true);
        oracle.delete(name);
      } else if (i % 3 === 0) {
        const nextVal: JsonValue = { id: i, updated: true };
        const swapped = await client.put(key, nextVal, { expected: oracle.get(name)! });
        expect(swapped.swapped).toBe(true);
        oracle.set(name, nextVal);
      }
    }

    expect(cluster.published.size).toBeGreaterThanOrEqual(5);

    const reversed = [...cluster.notices].reverse();
    for (const notice of reversed) {
      cluster.router.applyNotice(notice);
    }
    for (const notice of cluster.notices) {
      expect(cluster.router.applyNotice(notice)).toBe(false);
    }

    client.cache.evict();
    for (const [name, expectedVal] of oracle) {
      const got = await client.get(["acc-1", "ns-1", name]);
      expect(got).toMatchObject({ found: true, value: expectedVal });
    }

    const coldClient = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      getShard: (shardId) => {
        const shard = cluster.shards.get(shardId)!;
        return {
          put: async (key, value, expected) =>
            toWirePutResult(
              shard.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
              ),
            ),
          get: async (key) => toWireGetResult(shard.get(OrderedTerm.parse(key))),
          rm: async (key) => toWireRmResult(shard.rm(OrderedTerm.parse(key))),
          scanPage: async (cursor, endBound, limit) =>
            toWireScanPageResult(
              shard.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
              ),
            ),
        };
      },
    });

    const scanned: string[] = [];
    let cursor: ScanCursor | undefined;
    while (true) {
      const page = await coldClient.scan(cursor ?? ["acc-1", "ns-1"], { limit: 3 });
      for (const item of page.entries) {
        scanned.push(String(item.key.decode()[2]));
      }
      if (page.cursor === null) break;
      cursor = page.cursor;
    }

    expect(scanned).toEqual([...oracle.keys()].sort((a, b) => a.localeCompare(b)));
  });

  test("property-based randomized interleaving of put, CAS, rm, splits, late copies, aborts, evictions, and concurrent scans", async () => {
    type Op =
      | { kind: "put"; keyIdx: number; val: number }
      | { kind: "cas"; keyIdx: number; expected: number | null; val: number }
      | { kind: "rm"; keyIdx: number }
      | { kind: "split_begin"; shardIdx: number }
      | { kind: "split_copy"; wireIdx: number }
      | { kind: "split_commit"; shardIdx: number }
      | { kind: "split_abort"; shardIdx: number }
      | { kind: "router_notice"; noticeIdx: number }
      | { kind: "evict" }
      | { kind: "scan_step" };

    const arbOp: fc.Arbitrary<Op> = fc.oneof(
      {
        weight: 4,
        arbitrary: fc.record({
          kind: fc.constant("put" as const),
          keyIdx: fc.integer({ min: 0, max: 19 }),
          val: fc.integer({ min: 0, max: 5 }),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({
          kind: fc.constant("cas" as const),
          keyIdx: fc.integer({ min: 0, max: 19 }),
          expected: fc.oneof(fc.constant(null), fc.integer({ min: 0, max: 5 })),
          val: fc.integer({ min: 0, max: 5 }),
        }),
      },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("rm" as const),
          keyIdx: fc.integer({ min: 0, max: 19 }),
        }),
      },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("split_begin" as const),
          shardIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({
          kind: fc.constant("split_copy" as const),
          wireIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({
          kind: fc.constant("split_commit" as const),
          shardIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      {
        weight: 1,
        arbitrary: fc.record({
          kind: fc.constant("split_abort" as const),
          shardIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("router_notice" as const),
          noticeIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      { weight: 1, arbitrary: fc.record({ kind: fc.constant("evict" as const) }) },
      { weight: 3, arbitrary: fc.record({ kind: fc.constant("scan_step" as const) }) },
    );

    await fc.assert(
      fc.asyncProperty(fc.array(arbOp, { minLength: 20, maxLength: 80 }), async (ops) => {
        const cluster = new SimulatedKeystoneCluster();
        const client = cluster.makeClient();
        const oracle = new Map<number, number>();
        const everWritten = new Set<number>();

        let activeScan: {
          pre: Set<number>;
          seen: number[];
          cursor: ScanCursor | undefined;
        } | null = null;

        for (const op of ops) {
          const pubList = [...cluster.published];

          if (op.kind === "put" || op.kind === "cas") {
            const keyTerm = OrderedTerm.encode(["t", op.keyIdx]);
            const valEncoded = EncodedValue.encode(op.val);
            const expectedEncoded =
              op.kind === "put"
                ? undefined
                : op.expected === null
                  ? null
                  : EncodedValue.encode(op.expected);

            let shardId = client.cache.lookup(keyTerm).shardId;
            for (let hop = 0; hop < 32; hop++) {
              const res = cluster.shards.get(shardId)!.put(keyTerm, valEncoded, expectedEncoded);
              if (res.ok) {
                const current = oracle.get(op.keyIdx);
                if (op.kind === "put") {
                  expect(res.swapped).toBe(true);
                  oracle.set(op.keyIdx, op.val);
                  everWritten.add(op.keyIdx);
                } else {
                  const shouldSwap =
                    op.expected === null ? current === undefined : current === op.expected;
                  expect(res.swapped).toBe(shouldSwap);
                  if (shouldSwap) {
                    oracle.set(op.keyIdx, op.val);
                    everWritten.add(op.keyIdx);
                  }
                }
                break;
              }
              if (res.code === "MOVED") {
                client.cache.learn(res.splitKey, ShardId.parse(res.rightShardId));
                shardId = res.rightShardId;
                continue;
              }
              break;
            }
          } else if (op.kind === "rm") {
            const keyTerm = OrderedTerm.encode(["t", op.keyIdx]);
            let shardId = client.cache.lookup(keyTerm).shardId;
            for (let hop = 0; hop < 32; hop++) {
              const res = cluster.shards.get(shardId)!.rm(keyTerm);
              if (res.ok) {
                const existed = oracle.has(op.keyIdx);
                expect(res.deleted).toBe(existed);
                oracle.delete(op.keyIdx);
                if (activeScan !== null) activeScan.pre.delete(op.keyIdx);
                break;
              }
              if (res.code === "MOVED") {
                client.cache.learn(res.splitKey, ShardId.parse(res.rightShardId));
                shardId = res.rightShardId;
                continue;
              }
              break;
            }
          } else if (op.kind === "split_begin") {
            const target = pubList[op.shardIdx % pubList.length]!;
            cluster.beginSplit(ShardId.parse(target));
          } else if (op.kind === "split_copy") {
            const wireKeys = [...cluster.copyWire.keys()];
            if (wireKeys.length > 0) {
              const target = wireKeys[op.wireIdx % wireKeys.length]!;
              cluster.deliverCopy(target);
            }
          } else if (op.kind === "split_commit") {
            const target = pubList[op.shardIdx % pubList.length]!;
            const shard = cluster.shards.get(target)!;
            const meta = shard.meta();
            if (meta.status === "splitting" && meta.split !== null) {
              const rightShard = cluster.shards.get(meta.split.rightShardId)!;
              if (rightShard.meta().status === "active") {
                cluster.commitSplit(ShardId.parse(target));
              }
            }
          } else if (op.kind === "split_abort") {
            const target = pubList[op.shardIdx % pubList.length]!;
            cluster.abortSplit(ShardId.parse(target));
          } else if (op.kind === "router_notice") {
            if (cluster.notices.length > 0) {
              const notice = cluster.notices[op.noticeIdx % cluster.notices.length]!;
              cluster.router.applyNotice(notice);
            }
          } else if (op.kind === "evict") {
            client.cache.evict();
          } else if (op.kind === "scan_step") {
            if (activeScan === null) {
              activeScan = { pre: new Set(oracle.keys()), seen: [], cursor: undefined };
            }
            const page = await client.scan(activeScan.cursor ?? ["t"], { limit: 2 });
            for (const item of page.entries) {
              const idx = Number(item.key.decode()[1]);
              if (activeScan.seen.length > 0) {
                expect(idx).toBeGreaterThan(activeScan.seen[activeScan.seen.length - 1]!);
              }
              expect(everWritten.has(idx)).toBe(true);
              activeScan.seen.push(idx);
            }
            if (page.cursor === null) {
              const seenSet = new Set(activeScan.seen);
              for (const k of activeScan.pre) {
                expect(seenSet.has(k)).toBe(true);
              }
              activeScan = null;
            } else {
              activeScan.cursor = page.cursor;
            }
          }
        }

        // End-of-run check: every key matches oracle (present with exact value, or absent!)
        client.cache.evict();
        for (let k = 0; k < 20; k++) {
          const expected = oracle.get(k);
          const got = await client.get(["t", k]);
          if (expected === undefined) {
            expect(got).toEqual({ found: false, value: undefined });
          } else {
            expect(got).toMatchObject({ found: true, value: expected });
          }
        }

        // Verify published chain is strictly contiguous
        const chain: string[] = [];
        let cur: string | null = "shard-0";
        while (cur !== null) {
          chain.push(cur);
          const meta = cluster.shards.get(cur)!.meta();
          if (meta.rightShardId !== null) {
            const nextMeta = cluster.shards.get(meta.rightShardId)!.meta();
            expect(meta.hi).not.toBeNull();
            expect(meta.hi!.equals(nextMeta.lo)).toBe(true);
          } else {
            expect(meta.hi).toBeNull();
          }
          cur = meta.rightShardId;
        }
        expect(chain.length).toBe(cluster.published.size);
      }),
      { numRuns: 150 },
    );
  }, 15_000);
});
