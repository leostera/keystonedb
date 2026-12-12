import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { KeystoneClient } from "@keystonedb/client";
import {
  ShardId,
  StatsEpoch,
  Cursor,
  KeystoneInvalidScanLimitError,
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
  type SqlValue,
} from "@keystonedb/shared";
import { Durability, type DurableCall } from "durability";
import fc from "fast-check";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

interface SnapshotSqliteHost {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
  readonly durableStorage: DurableObjectStorage;
  readonly durableState: DurableObjectState;
  alarmTime: number | null;
  snapshot(): Uint8Array;
}

function createSqliteHostFromDb(db: Database): SnapshotSqliteHost {
  let txDepth = 0;
  let alarmTime: number | null = null;

  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      if (
        bindings.length === 0 &&
        !/^\s*(SELECT|PRAGMA|WITH)\b/i.test(query) &&
        !/\bRETURNING\b/i.test(query)
      ) {
        db.exec(query);
        return {
          toArray: () => [],
          one: () => {
            throw new Error(`Expected one row for query: ${query}`);
          },
        };
      }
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

  // Minimal DurableObjectStorage + DurableObjectState shim backed by real bun:sqlite
  // so we can run the real `Durability` engine and real SQLite binary snapshots (`db.serialize()`).
  const durableStorage = {
    sql,
    transactionSync: <T>(fn: () => T) => tx.transactionSync(fn),
    async transaction<T>(fn: (txn: DurableObjectStorage) => Promise<T>): Promise<T> {
      return fn(durableStorage);
    },
    async getAlarm() {
      return alarmTime;
    },
    async setAlarm(time: number | Date) {
      alarmTime = typeof time === "number" ? time : time.getTime();
    },
    async deleteAlarm() {
      alarmTime = null;
    },
  } as unknown as DurableObjectStorage;

  const waitUntilPromises: Promise<unknown>[] = [];
  const durableState = {
    storage: durableStorage,
    waitUntil(p: Promise<unknown>) {
      waitUntilPromises.push(p.catch(() => undefined));
    },
    blockConcurrencyWhile<T>(fn: () => Promise<T>): Promise<T> {
      return fn();
    },
  } as unknown as DurableObjectState;

  return {
    db,
    sql,
    tx,
    durableStorage,
    durableState,
    get alarmTime() {
      return alarmTime;
    },
    set alarmTime(v: number | null) {
      alarmTime = v;
    },
    snapshot() {
      return db.serialize();
    },
  };
}

function createSqliteHost(): SnapshotSqliteHost {
  return createSqliteHostFromDb(new Database(":memory:"));
}

function restoreSqliteHost(snapshot: Uint8Array): SnapshotSqliteHost {
  return createSqliteHostFromDb(Database.deserialize(snapshot));
}

describe("KEYSTONE bughunt repros", () => {
  test("BUG 3A: verbatim SQLite snapshot clones Durability calls onto R -> permanent split lockout at split_epoch=0", async () => {
    const leftHost = createSqliteHost();
    const leftCore = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    leftCore.initRoot();

    // Populate L with 4 keys
    for (let i = 0; i < 4; i++) {
      leftCore.put(OrderedTerm.encode(["t", i]), EncodedValue.encode(`v-${i}`));
    }

    let snapshotBytes: Uint8Array | null = null;
    const leftJobs = new Durability({
      context: leftHost.durableState,
      retries: { maxAttempts: 5 },
      handlers: {
        split: async ({ payload }: DurableCall<{ table: string }>) => {
          // Simulates KeystoneShardDO.splitNow() native snapshot path
          const began = leftCore.beginSplit(ShardId.parse("shard-R"));
          if (began === null) return false;
          // L takes verbatim SQLite snapshot while `split:my-table:0` is pending in `durability_calls`
          snapshotBytes = leftHost.snapshot();
          return payload.table.length > 0;
        },
      },
    });

    await leftJobs.split({ id: "split:my-table:0", payload: { table: "my-table" } });
    // Trigger alarm/drain so handler executes
    await leftJobs.alarm();
    expect(snapshotBytes).not.toBeNull();

    // R restores L's verbatim SQLite snapshot and calls settleFromSnapshot()
    const rightHost = restoreSqliteHost(snapshotBytes!);
    const rightCore = new KeystoneShardCore(ShardId.parse("shard-R"), rightHost.sql, rightHost.tx);
    expect(rightCore.settleFromSnapshot().settled).toBe(true);
    expect(rightCore.splitEpoch()).toBe(StatsEpoch.ZERO);

    // Inspect R's cloned `durability_calls` table!
    const clonedCalls = rightHost.sql
      .exec("SELECT id, operation, status FROM durability_calls")
      .toArray();
    // BUG: R inherited L's `split:my-table:0` row!
    expect(clonedCalls.length).toBe(0);
  });

  test("BUG 3B: verbatim SQLite snapshot + R alarm firing before settleSnapshot -> self-loop & total data loss", async () => {
    const leftHost = createSqliteHost();
    const leftCore = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    leftCore.initRoot();
    for (let i = 0; i < 4; i++) {
      leftCore.put(OrderedTerm.encode(["t", i]), EncodedValue.encode(`v-${i}`));
    }

    // L begins split to shard-R at mid = ["t", 2] and takes verbatim SQLite snapshot
    const mid = OrderedTerm.encode(["t", 2]);
    const payload = leftCore.beginSplit(ShardId.parse("shard-R"), mid);
    expect(payload).not.toBeNull();
    const snapshot = leftHost.snapshot();

    // R wakes on L's verbatim snapshot BEFORE settleSnapshot() runs
    const rightHost = restoreSqliteHost(snapshot);
    const rightCore = new KeystoneShardCore(ShardId.parse("shard-R"), rightHost.sql, rightHost.tx);

    // Suppose R's cloned Durability `split` alarm runs R.splitNow() before L's settleSnapshot():
    // R sees status === "splitting" with split.rightShardId === "shard-R" (ITSELF!).
    // In KeystoneShardDO.splitNow(), R enters crash recovery and calls commitSplit() after
    // applySplitCopy(R) returns { applied: false } (which copyToRightShard ignores!).
    const rMetaBefore = rightCore.meta();
    expect(rMetaBefore.status).toBe("splitting");
    expect(rMetaBefore.split?.rightShardId).toBe(ShardId.parse("shard-R"));

    // R's commitSplit() runs on L's cloned splitting state!
    const selfCommit = rightCore.commitSplit();
    // BUG: commitSplit() SHOULD NOT have committed L's split on R (split_from_id === "shard-L" !== "shard-R")!
    expect(selfCommit).toBeNull();
    expect(rightCore.meta().rightShardId).not.toBe("shard-R");
  });

  test("BUG 4: touching unused non-root shard triggers initRoot() -> applySplitCopy returns applied:false -> ignored -> total data loss", () => {
    const leftHost = createSqliteHost();
    const rightHost = createSqliteHost();
    const leftCore = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    const rightCore = new KeystoneShardCore(ShardId.parse("shard-R"), rightHost.sql, rightHost.tx);
    leftCore.initRoot();

    for (let i = 0; i < 4; i++) {
      leftCore.put(OrderedTerm.encode(["t", i]), EncodedValue.encode(`v-${i}`));
    }

    const mid = OrderedTerm.encode(["t", 2]);
    const payload = leftCore.beginSplit(ShardId.parse("shard-R"), mid)!;

    // Simulate KeystoneShardDO.get/stats/put hitting unused non-root shard R before applySplitCopy:
    // KeystoneShardDO unconditionally runs: `if (this.core.meta().status === "unused") this.core.initRoot();`
    rightCore.initRoot();

    // Now applySplitCopy arrives at R:
    const applied = rightCore.applySplitCopy(payload);
    // applySplitCopy sees status !== "unused" and returns { applied: false }!
    expect(applied.applied).toBe(false);

    // AND on the snapshot path: settleFromSnapshot() ALSO falsely reports settled: true!
    const settled = rightCore.settleFromSnapshot();
    // BUG: settleFromSnapshot() returns { settled: true } even though R is an empty root shard (lo = EMPTY != mid)!
    expect(settled.settled).toBe(false);
  });

  test("BUG 5: concurrent splitNow() race commits uncopied unused shard R2 -> total data loss", () => {
    const leftHost = createSqliteHost();
    const r1Host = createSqliteHost();
    const r2Host = createSqliteHost();
    const leftCore = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    const r1Core = new KeystoneShardCore(ShardId.parse("shard-R1"), r1Host.sql, r1Host.tx);
    const r2Core = new KeystoneShardCore(ShardId.parse("shard-R2"), r2Host.sql, r2Host.tx);
    leftCore.initRoot();

    for (let i = 0; i < 4; i++) {
      leftCore.put(OrderedTerm.encode(["t", i]), EncodedValue.encode(`v-${i}`));
    }

    // Call A starts split into R1
    const p1 = leftCore.beginSplit(ShardId.parse("shard-R1"), OrderedTerm.encode(["t", 2]))!;
    // Call B enters splitNow() while A is awaiting slow copy, fails fast, aborts!
    expect(leftCore.abortSplit()).toBe(true);
    // Call C starts a new split into R2 (R2 has NOT received its copy yet — still unused!)
    const p2 = leftCore.beginSplit(ShardId.parse("shard-R2"), OrderedTerm.encode(["t", 3]))!;
    expect(p2).not.toBeNull();
    // Call A's copy to R1 finally succeeds...
    expect(r1Core.applySplitCopy(p1).applied).toBe(true);
    // ...and Call A calls leftCore.commitSplit(ShardId.parse("shard-R1")) guarded by its rightShardId!
    const notice = leftCore.commitSplit(ShardId.parse("shard-R1"));
    // Guard rejects committing R2 when Call A was copying R1!
    expect(notice).toBeNull();
    expect(leftCore.meta().status).toBe("splitting");
    expect(leftCore.meta().split?.rightShardId).toBe(ShardId.parse("shard-R2"));
    expect(r2Core.meta().status).toBe("unused");
    // Key ["t", 3] is STILL safely present on shard-L!
    expect(leftCore.get(OrderedTerm.encode(["t", 3]))).toMatchObject({
      ok: true,
      found: true,
    });
  });

  test("BUG 6: KeystoneClient.warmFromRouter() fails hard on router RPC error instead of falling back to root shard + MOVED", async () => {
    const rootHost = createSqliteHost();
    const rootCore = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
    rootCore.initRoot();
    rootCore.put(OrderedTerm.encode(["k"]), EncodedValue.encode("ok"));

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      getShard: () => ({
        put: async (k, v, e) =>
          toWirePutResult(
            rootCore.put(
              OrderedTerm.parse(k),
              EncodedValue.parse(v),
              e === undefined ? undefined : e === null ? null : EncodedValue.parse(e),
            ),
          ),
        get: async (k) => toWireGetResult(rootCore.get(OrderedTerm.parse(k))),
        rm: async (k) => toWireRmResult(rootCore.rm(OrderedTerm.parse(k))),
        scanPage: async (c, e, l) =>
          toWireScanPageResult(
            rootCore.scanPage(Cursor.fromBytes(c), e !== null ? Cursor.fromBytes(e) : null, l),
          ),
      }),
      router: {
        snapshot: async () => {
          throw new Error("router-do-unavailable");
        },
      },
    });

    // Router is supposed to be best-effort (MOVED heals caches), so get() should succeed via root shard!
    expect(await client.get(["k"])).toMatchObject({ found: true, value: "ok" });
  });

  test("BUG 7: scan() and scanPage() accept NaN, Infinity, and fractional limits", async () => {
    const rootHost = createSqliteHost();
    const rootCore = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
    rootCore.initRoot();
    rootCore.put(OrderedTerm.encode(["a", 1]), EncodedValue.encode(1));
    rootCore.put(OrderedTerm.encode(["a", 2]), EncodedValue.encode(2));

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      getShard: () => ({
        put: async () => ({ ok: false, code: "RETRY" }),
        get: async () => ({ ok: true, found: false }),
        rm: async () => ({ ok: false, code: "RETRY" }),
        scanPage: async (c, e, l) =>
          toWireScanPageResult(
            rootCore.scanPage(Cursor.fromBytes(c), e !== null ? Cursor.fromBytes(e) : null, l),
          ),
      }),
    });

    for (const badLimit of [Number.NaN, Number.POSITIVE_INFINITY, 1.5]) {
      let clientErr: unknown;
      try {
        await client.scan(["a"], { limit: badLimit });
      } catch (err) {
        clientErr = err;
      }
      expect(clientErr).toBeInstanceOf(KeystoneInvalidScanLimitError);

      let coreErr: unknown;
      try {
        rootCore.scanPage(Cursor.START, null, badLimit);
      } catch (err) {
        coreErr = err;
      }
      expect(coreErr).toBeInstanceOf(KeystoneInvalidScanLimitError);
    }
  });

  test("fast-check: multi-scanner concurrent pagination with empty key, NUL bytes, cascading splits, CAS, rm, and evictions", async () => {
    type Op =
      | { kind: "put"; keyIdx: number; val: number }
      | { kind: "rm"; keyIdx: number }
      | { kind: "split_begin"; shardIdx: number }
      | { kind: "split_copy"; wireIdx: number }
      | { kind: "split_commit"; shardIdx: number }
      | { kind: "split_abort"; shardIdx: number }
      | { kind: "evict" }
      | { kind: "scan_step"; scannerIdx: number; limit: number };

    // Adversarial keyset: includes empty tuple, strings with NUL, nested tuples, negative bigints, floats
    const ADVERSARIAL_KEYS = [
      [],
      [null],
      [false],
      [true],
      [-Infinity],
      [-0],
      [0],
      [Infinity],
      [-100000000000000000000n],
      [0n],
      [100000000000000000000n],
      [""],
      ["", "a"],
      ["\0"],
      ["a"],
      ["a", "b"],
      ["a\0"],
      [[]],
      [[], "x"],
      [[null]],
    ] as const;

    const arbOp: fc.Arbitrary<Op> = fc.oneof(
      {
        weight: 4,
        arbitrary: fc.record({
          kind: fc.constant("put" as const),
          keyIdx: fc.integer({ min: 0, max: ADVERSARIAL_KEYS.length - 1 }),
          val: fc.integer({ min: 0, max: 3 }),
        }),
      },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("rm" as const),
          keyIdx: fc.integer({ min: 0, max: ADVERSARIAL_KEYS.length - 1 }),
        }),
      },
      {
        weight: 3,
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
      { weight: 1, arbitrary: fc.record({ kind: fc.constant("evict" as const) }) },
      {
        weight: 4,
        arbitrary: fc.record({
          kind: fc.constant("scan_step" as const),
          scannerIdx: fc.integer({ min: 0, max: 2 }),
          limit: fc.integer({ min: 1, max: 4 }),
        }),
      },
    );

    await fc.assert(
      fc.asyncProperty(fc.array(arbOp, { minLength: 25, maxLength: 90 }), async (ops) => {
        const shards = new Map<string, KeystoneShardCore>();
        const rootHost = createSqliteHost();
        const root = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
        root.initRoot();
        shards.set("shard-0", root);

        const routerHost = createSqliteHost();
        const router = new KeystoneRouterCore(
          ShardId.parse("shard-0"),
          routerHost.sql,
          routerHost.tx,
        );
        const copyWire = new Map<string, ReturnType<KeystoneShardCore["beginSplit"]>>();
        const published = new Set<string>(["shard-0"]);
        let nextShard = 1;

        const client = new KeystoneClient({
          rootShardId: ShardId.parse("shard-0"),
          getShard: (shardId) => {
            const shard = shards.get(shardId)!;
            return {
              put: async (k, v, e) =>
                toWirePutResult(
                  shard.put(
                    OrderedTerm.parse(k),
                    EncodedValue.parse(v),
                    e === undefined ? undefined : e === null ? null : EncodedValue.parse(e),
                  ),
                ),
              get: async (k) => toWireGetResult(shard.get(OrderedTerm.parse(k))),
              rm: async (k) => toWireRmResult(shard.rm(OrderedTerm.parse(k))),
              scanPage: async (c, e, l) =>
                toWireScanPageResult(
                  shard.scanPage(Cursor.fromBytes(c), e !== null ? Cursor.fromBytes(e) : null, l),
                ),
            };
          },
          router: { snapshot: async () => router.snapshot().map(toWireRouteEntry) },
          onRetryDelay: async () => {},
        });

        const oracle = new Map<string, JsonValue>();
        const everWritten = new Set<string>();
        const scanners: Array<{
          pre: Set<string>;
          seen: OrderedTerm[];
          seenHex: Set<string>;
          cursor: ScanCursor | undefined;
        } | null> = [null, null, null];

        for (const op of ops) {
          const pubList = [...published];
          if (op.kind === "put") {
            const term = OrderedTerm.encode(ADVERSARIAL_KEYS[op.keyIdx]!);
            const valEnc = EncodedValue.encode(op.val);
            let shardId = client.cache.lookup(term).shardId;
            for (let hop = 0; hop < 32; hop++) {
              const res = shards.get(shardId)!.put(term, valEnc);
              if (res.ok) {
                oracle.set(term.toHex(), op.val);
                everWritten.add(term.toHex());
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
            const term = OrderedTerm.encode(ADVERSARIAL_KEYS[op.keyIdx]!);
            let shardId = client.cache.lookup(term).shardId;
            for (let hop = 0; hop < 32; hop++) {
              const res = shards.get(shardId)!.rm(term);
              if (res.ok) {
                oracle.delete(term.toHex());
                for (const sc of scanners) {
                  if (sc !== null) sc.pre.delete(term.toHex());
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
          } else if (op.kind === "split_begin") {
            const target = pubList[op.shardIdx % pubList.length]!;
            const shard = shards.get(target)!;
            const rId = `shard-${nextShard++}`;
            const rHost = createSqliteHost();
            shards.set(rId, new KeystoneShardCore(ShardId.parse(rId), rHost.sql, rHost.tx));
            const payload = shard.beginSplit(ShardId.parse(rId));
            if (payload !== null) {
              copyWire.set(rId, payload);
            }
          } else if (op.kind === "split_copy") {
            const keys = [...copyWire.keys()];
            if (keys.length > 0) {
              const rId = keys[op.wireIdx % keys.length]!;
              const payload = copyWire.get(rId);
              if (payload !== null && payload !== undefined) {
                shards.get(rId)!.applySplitCopy(payload);
              }
            }
          } else if (op.kind === "split_commit") {
            const target = pubList[op.shardIdx % pubList.length]!;
            const shard = shards.get(target)!;
            const meta = shard.meta();
            if (meta.status === "splitting" && meta.split !== null) {
              if (shards.get(meta.split.rightShardId)!.meta().status === "active") {
                const notice = shard.commitSplit();
                if (notice !== null) {
                  published.add(notice.rightShardId);
                  router.applyNotice(notice);
                }
              }
            }
          } else if (op.kind === "split_abort") {
            const target = pubList[op.shardIdx % pubList.length]!;
            shards.get(target)!.abortSplit();
          } else if (op.kind === "evict") {
            client.cache.evict();
          } else if (op.kind === "scan_step") {
            let sc = scanners[op.scannerIdx] ?? null;
            if (sc === null) {
              sc = { pre: new Set(oracle.keys()), seen: [], seenHex: new Set(), cursor: undefined };
              scanners[op.scannerIdx] = sc;
            }
            const page = await client.scan(sc.cursor ?? [], { limit: op.limit });
            for (const item of page.entries) {
              const hex = item.key.toHex();
              // Strictly increasing, no duplicates, no phantoms
              const prev = sc.seen.at(-1);
              if (prev !== undefined) {
                expect(item.key.gt(prev)).toBe(true);
              }
              expect(sc.seenHex.has(hex)).toBe(false);
              expect(everWritten.has(hex)).toBe(true);
              sc.seen.push(item.key);
              sc.seenHex.add(hex);
            }
            if (page.cursor === null) {
              for (const preHex of sc.pre) {
                expect(sc.seenHex.has(preHex)).toBe(true);
              }
              scanners[op.scannerIdx] = null;
            } else {
              sc.cursor = page.cursor;
            }
          }
        }
      }),
      { numRuns: 100 },
    );
  });
});
