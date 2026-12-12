import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  KeystoneClient,
  KeystoneReadCache,
  MemoryReadCacheStore,
  type KeystoneShardClientStub,
} from "@keystonedb/client";
import {
  ColocationDepth,
  EncodedValue,
  KeystoneColocationError,
  KeystoneInvalidSplitPointError,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  toWireTxResult,
  fromWireTxCheck,
  fromWireTxOp,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
  type TupleKey,
  type WatchLogEntry,
} from "@keystonedb/shared";
import { KeystoneShardCore, ShardLoadTracker } from "../src/core.ts";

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

function makeStub(core: KeystoneShardCore, getNowMs?: () => number): KeystoneShardClientStub {
  const now = () => (getNowMs !== undefined ? getNowMs() : Date.now());
  return {
    put: async (key, value, expected, _issuedAt, recordOutbox, expiresAtMs, expectedVersion) =>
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
            nowMs: now(),
            ...(recordOutbox !== undefined ? { recordOutbox } : {}),
            ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
            ...(expectedVersion !== undefined
              ? { expectedVersion: LamportVersion.parse(expectedVersion) }
              : {}),
          },
        ),
      ),
    batchPut: async (entries) =>
      core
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
          { nowMs: now() },
        )
        .map(toWirePutResult),
    tx: async (group, checks, ops) =>
      toWireTxResult(
        core.tx(OrderedTerm.parse(group), checks.map(fromWireTxCheck), ops.map(fromWireTxOp), {
          nowMs: now(),
        }),
      ),
    get: async (key) => toWireGetResult(core.get(OrderedTerm.parse(key), now())),
    rm: async (key, expected, _issuedAt, recordOutbox, expectedVersion) =>
      toWireRmResult(
        core.rm(
          OrderedTerm.parse(key),
          expected !== undefined ? EncodedValue.parse(expected) : undefined,
          {
            nowMs: now(),
            ...(recordOutbox !== undefined ? { recordOutbox } : {}),
            ...(expectedVersion !== undefined
              ? { expectedVersion: LamportVersion.parse(expectedVersion) }
              : {}),
          },
        ),
      ),
    scanPage: async (cursor, endBound, limit, _issuedAt, traceScanId, direction) =>
      toWireScanPageResult(
        core.scanPage(
          OrderedTerm.parse(cursor).toCursor(),
          endBound !== null ? OrderedTerm.parse(endBound).toCursor() : null,
          limit,
          direction ?? "asc",
          traceScanId,
          now(),
        ),
      ),
  };
}

describe("Per-row version + expectedVersion CAS + Colocated Multi-Key tx()", () => {
  test("per-row version CAS protects against ABA, respects lazy TTL expiry, and recovers clock across DO eviction", async () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    let nowMs = 10_000;
    const core = new KeystoneShardCore(shardId, host.sql, host.tx);
    core.initRoot(TableName.parse("items"));

    const client = new KeystoneClient({
      rootShardId: shardId,
      getShard: () => makeStub(core, () => nowMs),
    });

    // 1. Initial put allocates version 1; get() returns version 1
    const p1 = await client.put(["item", "a"], { step: 1 });
    expect(p1.swapped).toBe(true);
    expect(p1.version).toBe(LamportVersion.parse(1));

    const g1 = await client.get(["item", "a"]);
    expect(g1).toEqual({ found: true, value: { step: 1 }, version: LamportVersion.parse(1) });

    // 2. Wrong expectedVersion fails and returns live version
    const badPut = await client.put(["item", "a"], { step: 2 }, { expectedVersion: 99 });
    expect(badPut.swapped).toBe(false);
    expect(badPut.version).toBe(LamportVersion.parse(1));

    // 3. Matching expectedVersion succeeds and advances version
    const p2 = await client.put(["item", "a"], { step: 2 }, { expectedVersion: p1.version! });
    expect(p2.swapped).toBe(true);
    expect(p2.version).toBe(LamportVersion.parse(2));

    // 4. ABA protection: delete + re-insert with same value gets a higher version, rejecting old version
    const del = await client.rm(["item", "a"], { expectedVersion: p2.version! });
    expect(del.deleted).toBe(true);
    expect(del.version).toBe(LamportVersion.parse(3));

    const reinsert = await client.put(["item", "a"], { step: 2 });
    expect(reinsert.swapped).toBe(true);
    expect(reinsert.version).toBe(LamportVersion.parse(4));
    const abaAttempt = await client.put(
      ["item", "a"],
      { step: 3 },
      { expectedVersion: p2.version! },
    );
    expect(abaAttempt.swapped).toBe(false);
    expect(abaAttempt.version).toBe(LamportVersion.parse(4));

    // 5. Lazy TTL expiry: expectedVersion NEVER matches an expired row
    const ttlPut = await client.put(
      ["item", "lease"],
      { holder: "w1" },
      { expiresAtMs: nowMs + 500 },
    );
    expect(ttlPut.swapped).toBe(true);
    nowMs += 600;
    expect(await client.get(["item", "lease"])).toEqual({ found: false, value: undefined });
    const expiredCas = await client.put(
      ["item", "lease"],
      { holder: "w2" },
      { expectedVersion: ttlPut.version! },
    );
    expect(expiredCas.swapped).toBe(false);
    expect(expiredCas.version).toBeUndefined();
    const expiredRm = await client.rm(["item", "lease"], { expectedVersion: ttlPut.version! });
    expect(expiredRm.deleted).toBe(false);

    // 6. Unclean DO eviction after idle buffered writes recovers MAX(keystone_kv.version)
    const beforeEvict = await client.put(["item", "evict"], { n: 1 });
    const coldCore = new KeystoneShardCore(shardId, host.sql, host.tx);
    const afterEvict = coldCore.put(
      OrderedTerm.encode(["item", "evict"]),
      EncodedValue.encode({ n: 2 }),
      undefined,
      { expectedVersion: beforeEvict.version!, nowMs },
    );
    expect(afterEvict.ok && afterEvict.swapped).toBe(true);
    if (afterEvict.ok) {
      expect(afterEvict.version!).toBeGreaterThan(beforeEvict.version!);
    }
  });

  test("KeystoneReadCache preserves row version across L1 hits and invalidates mutated tx() keys", async () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const core = new KeystoneShardCore(shardId, host.sql, host.tx);
    core.initRoot(TableName.parse("cached"), null, ColocationDepth.parse(2));

    const client = new KeystoneClient({
      rootShardId: shardId,
      colocationDepth: 2,
      getShard: () => makeStub(core),
    });
    const cache = new KeystoneReadCache(client, {
      ttlMs: 30_000,
      l1: new MemoryReadCacheStore(64),
    });

    const p1 = await cache.put(["h", "m1", "k"], { v: 1 });
    const g1 = await cache.get(["h", "m1", "k"]);
    const g2 = await cache.get(["h", "m1", "k"]); // L1 hit
    expect(g1).toEqual({ found: true, value: { v: 1 }, version: p1.version! });
    expect(g2).toEqual({ found: true, value: { v: 1 }, version: p1.version! });

    const txRes = await cache.tx({
      checks: [{ key: ["h", "m1", "k"], expectedVersion: p1.version! }],
      ops: [{ op: "put", key: ["h", "m1", "k"], value: { v: 2 } }],
    });
    expect(txRes.committed).toBe(true);
    if (txRes.committed) {
      const g3 = await cache.get(["h", "m1", "k"]);
      expect(g3).toEqual({ found: true, value: { v: 2 }, version: txRes.versions[0]! });
    }
  });

  test("colocationDepth aligns byte-median, row-median, and hot-key splits, refuses unaligned mid & single-group splits", () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const core = new KeystoneShardCore(shardId, host.sql, host.tx);
    core.initRoot(TableName.parse("acct"), null, ColocationDepth.parse(2));

    // Rejects key shorter than colocationDepth=2
    expect(() => core.put(OrderedTerm.encode(["h"]), EncodedValue.encode("bad"))).toThrow(
      KeystoneColocationError,
    );

    // Rejects mismatched colocationDepth
    expect(() => core.setColocationDepth(ColocationDepth.parse(3))).toThrow(
      KeystoneColocationError,
    );

    // Single group with 10 keys -> unsplittable (returns null, never cuts inside group!)
    for (let i = 0; i < 10; i += 1) {
      core.put(OrderedTerm.encode(["h", "mac1", "k", i]), EncodedValue.encode({ i }));
    }
    expect(core.pickByteMedianSplitKey()).toBeNull();
    expect(core.pickMedianSplitKey()).toBeNull();
    expect(core.beginSplit(ShardId.parse("shard-1"))).toBeNull();

    // Unaligned explicitMid inside group ["h", "mac1"] is rejected!
    expect(() =>
      core.beginSplit(ShardId.parse("shard-1"), OrderedTerm.encode(["h", "mac1", "k", 5])),
    ).toThrow(KeystoneInvalidSplitPointError);

    // Add second group ["h", "mac2"] -> splitter picks exact boundary ["h", "mac2"]!
    for (let i = 0; i < 4; i += 1) {
      core.put(OrderedTerm.encode(["h", "mac2", "k", i]), EncodedValue.encode({ i }));
    }
    const mid = core.pickByteMedianSplitKey();
    expect(mid?.decode()).toEqual(["h", "mac2"]);

    // Hot-key split tracker also aligns to colocationDepth=2
    const tracker = new ShardLoadTracker();
    for (let i = 0; i < 20; i += 1) {
      tracker.record(1_000, OrderedTerm.encode(["h", "mac1", "hot", i]));
    }
    for (let i = 0; i < 10; i += 1) {
      tracker.record(1_000, OrderedTerm.encode(["h", "mac2", "hot", i]));
    }
    const hotMid = tracker.pickHotKeySplitPoint(OrderedTerm.EMPTY, null, 2);
    expect(hotMid?.decode()).toEqual(["h", "mac2"]);

    // Split copy preserves colocationDepth AND exact per-row versions!
    const payload = core.beginSplit(ShardId.parse("shard-1"));
    expect(payload).not.toBeNull();
    expect(payload!.lo.decode()).toEqual(["h", "mac2"]);
    expect(payload!.colocationDepth).toBe(ColocationDepth.parse(2));
    expect(payload!.entries).toHaveLength(4);
    expect(payload!.entries.every((e) => (e.version ?? 0) > 0)).toBe(true);

    const rightHost = createSqliteHost();
    const rightCore = new KeystoneShardCore(ShardId.parse("shard-1"), rightHost.sql, rightHost.tx);
    const copied = rightCore.applySplitCopy(payload!, "acct");
    expect(copied.applied).toBe(true);
    expect(rightCore.colocationDepth()).toBe(ColocationDepth.parse(2));
    const rightRow = rightCore.get(OrderedTerm.encode(["h", "mac2", "k", 0]));
    expect(rightRow.ok && rightRow.found && rightRow.version).toBe(payload!.entries[0]!.version!);
  });

  test("O(1) colocated tx() end-to-end: atomic enqueue, 1-RTT conflict reads, cancel vs drain race, watch events, and split chasing", async () => {
    const shards = new Map<ShardId, KeystoneShardCore>();
    const rootId = ShardId.parse("shard-0");
    const rootHost = createSqliteHost();
    const rootCore = new KeystoneShardCore(rootId, rootHost.sql, rootHost.tx);
    rootCore.initRoot(TableName.parse("axo-acct-1"), null, ColocationDepth.parse(2));
    shards.set(rootId, rootCore);

    let nowMs = 50_000;
    const watchEvents: WatchLogEntry[] = [];

    const client = new KeystoneClient({
      rootShardId: rootId,
      colocationDepth: 2,
      getShard: (sid) => {
        const c = shards.get(sid);
        if (c === undefined) throw new Error(`Unknown shard ${sid}`);
        return {
          ...makeStub(c, () => nowMs),
          tx: async (group, checks, ops) =>
            toWireTxResult(
              c.tx(OrderedTerm.parse(group), checks.map(fromWireTxCheck), ops.map(fromWireTxOp), {
                nowMs,
                onCommittedEvent: (ev) => watchEvents.push(ev),
              }),
            ),
        };
      },
    });

    // Rejects cross-group keys in tx()
    let crossErr: unknown;
    try {
      await client.tx({
        checks: [{ key: ["h", "mac1", "a"], ifAbsent: true }],
        ops: [{ op: "put", key: ["h", "mac2", "b"], value: 1 }],
      });
    } catch (err) {
      crossErr = err;
    }
    expect(crossErr).toBeInstanceOf(KeystoneColocationError);

    // Seed owner records across 2 hosts
    await client.put(["h", "mac1", "owner", "cli1", "ag1"], "active");
    await client.put(["h", "mac2", "owner", "cli1", "ag2"], "active");

    // Split between mac1 and mac2 while client still has stale root cache -> client chases MOVED!
    const rightId = ShardId.parse("shard-1");
    const rightHost = createSqliteHost();
    const rightCore = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    shards.set(rightId, rightCore);
    const splitPayload = rootCore.beginSplit(rightId);
    expect(splitPayload!.lo.decode()).toEqual(["h", "mac2"]);
    rightCore.applySplitCopy(splitPayload!, "axo-acct-1");
    rootCore.commitSplit(rightId);

    // Atomic enqueue on mac2 (chases MOVED from shard-0 -> shard-1 in 1 retry)
    const idempKey: TupleKey = ["h", "mac2", "idemp", "cli1", "ag2", "req-1"];
    const subKey: TupleKey = ["h", "mac2", "sub", "sub-1"];
    const inboxKey: TupleKey = ["h", "mac2", "inbox", 1_000, "sub-1"];
    const qlenKey: TupleKey = ["h", "mac2", "qlen", "ag2"];

    const enq = await client.tx({
      checks: [
        { key: ["h", "mac2", "owner", "cli1", "ag2"], expected: "active" },
        { key: idempKey, ifAbsent: true },
        { key: qlenKey, ifAbsent: true },
      ],
      ops: [
        {
          op: "put",
          key: idempKey,
          value: { submissionId: "sub-1", fp: "abc" },
          ttlMs: 86_400_000,
        },
        { op: "put", key: subKey, value: { state: "queued", text: "hello" } },
        { op: "put", key: inboxKey, value: { subId: "sub-1" } },
        { op: "put", key: qlenKey, value: 1 },
      ],
    });
    expect(enq.committed).toBe(true);
    if (!enq.committed) return;
    expect(enq.versions).toHaveLength(4);
    expect(watchEvents).toHaveLength(4);
    const subVer = enq.versions[1]!;
    const qlenVer = enq.versions[3]!;

    // Duplicate enqueue resolves idempotency conflict in 1 RTT with current value + version + expiresAtMs!
    const dup = await client.tx({
      checks: [
        { key: ["h", "mac2", "owner", "cli1", "ag2"], expected: "active" },
        { key: idempKey, ifAbsent: true },
      ],
      ops: [{ op: "put", key: ["h", "mac2", "sub", "sub-2"], value: { state: "queued" } }],
    });
    expect(dup.committed).toBe(false);
    if (!dup.committed) {
      expect(dup.conflict.checkIndex).toBe(1);
      expect(dup.conflict.key).toEqual(idempKey);
      expect(dup.conflict.found).toBe(true);
      expect(dup.conflict.value).toEqual({ submissionId: "sub-1", fp: "abc" });
      expect(dup.conflict.version).toBe(enq.versions[0]!);
      expect(dup.conflict.expiresAtMs).toBeGreaterThan(Date.now());
    }
    // Zero partial writes on conflict: sub-2 does NOT exist!
    expect(await client.get(["h", "mac2", "sub", "sub-2"])).toEqual({
      found: false,
      value: undefined,
    });

    // Atomic cancel vs drain race using expectedVersion CAS (0 large payloads sent on wire!)
    const drainAck = await client.tx({
      checks: [
        { key: subKey, expectedVersion: subVer },
        { key: qlenKey, expectedVersion: qlenVer },
      ],
      ops: [
        { op: "put", key: subKey, value: { state: "delivered", deliveredAt: nowMs } },
        { op: "rm", key: inboxKey },
        { op: "rm", key: qlenKey },
      ],
    });
    expect(drainAck.committed).toBe(true);

    // Racing cancel with stale subVer sees live delivered state & version in 1 RTT!
    const lateCancel = await client.tx({
      checks: [{ key: subKey, expectedVersion: subVer }],
      ops: [
        { op: "put", key: subKey, value: { state: "cancelled" } },
        { op: "rm", key: inboxKey },
      ],
    });
    expect(lateCancel.committed).toBe(false);
    if (!lateCancel.committed) {
      expect(lateCancel.conflict.found).toBe(true);
      expect(lateCancel.conflict.value).toEqual({ state: "delivered", deliveredAt: nowMs });
      expect(lateCancel.conflict.version).toBe(
        drainAck.committed ? drainAck.versions[0]! : LamportVersion.ZERO,
      );
    }
    expect(await client.get(inboxKey)).toEqual({ found: false, value: undefined });
    expect(await client.get(qlenKey)).toEqual({ found: false, value: undefined });
  });

  test("fast-check: randomized colocated tx(), put, rm, TTL expiry, and group-aligned splits match exact oracle", async () => {
    const groups = ["g0", "g1", "g2", "g3"] as const;
    const slots = ["s0", "s1", "s2"] as const;

    type Step =
      | {
          readonly kind: "put";
          readonly g: number;
          readonly s: number;
          readonly val: number;
          readonly ttl: boolean;
        }
      | {
          readonly kind: "tx";
          readonly g: number;
          readonly s0: number;
          readonly s1: number;
          readonly mode: number;
          readonly val: number;
        }
      | { readonly kind: "rm"; readonly g: number; readonly s: number }
      | { readonly kind: "tick" }
      | { readonly kind: "split" };

    const stepArb: fc.Arbitrary<Step> = fc.oneof(
      fc.record({
        kind: fc.constant("put" as const),
        g: fc.integer({ min: 0, max: 3 }),
        s: fc.integer({ min: 0, max: 2 }),
        val: fc.integer({ min: 1, max: 5 }),
        ttl: fc.boolean(),
      }),
      fc.record({
        kind: fc.constant("tx" as const),
        g: fc.integer({ min: 0, max: 3 }),
        s0: fc.integer({ min: 0, max: 2 }),
        s1: fc.integer({ min: 0, max: 2 }),
        mode: fc.integer({ min: 0, max: 3 }),
        val: fc.integer({ min: 1, max: 5 }),
      }),
      fc.record({
        kind: fc.constant("rm" as const),
        g: fc.integer({ min: 0, max: 3 }),
        s: fc.integer({ min: 0, max: 2 }),
      }),
      fc.constant({ kind: "tick" as const }),
      fc.constant({ kind: "split" as const }),
    );

    await fc.assert(
      fc.asyncProperty(fc.array(stepArb, { minLength: 10, maxLength: 40 }), async (steps) => {
        const shards = new Map<ShardId, KeystoneShardCore>();
        const rootId = ShardId.parse("shard-0");
        const rootHost = createSqliteHost();
        const rootCore = new KeystoneShardCore(rootId, rootHost.sql, rootHost.tx);
        rootCore.initRoot(TableName.parse("prop"), null, ColocationDepth.parse(2));
        shards.set(rootId, rootCore);
        let nextShardNum = 1;
        let nowMs = 1_000;

        const client = new KeystoneClient({
          rootShardId: rootId,
          colocationDepth: 2,
          getShard: (sid) => {
            const c = shards.get(sid);
            if (c === undefined) throw new Error(`Unknown shard ${sid}`);
            return makeStub(c, () => nowMs);
          },
        });

        const oracle = new Map<
          string,
          { value: number; version: LamportVersion; expiresAtMs: number | null }
        >();
        const liveOf = (kStr: string) => {
          const e = oracle.get(kStr);
          if (e === undefined) return null;
          if (e.expiresAtMs !== null && e.expiresAtMs <= nowMs) return null;
          return e;
        };

        for (const step of steps) {
          if (step.kind === "tick") {
            nowMs += 500;
            continue;
          }
          if (step.kind === "split") {
            for (const c of Array.from(shards.values())) {
              const sid = ShardId.parse(`shard-${nextShardNum}`);
              const payload = c.beginSplit(sid);
              if (payload !== null) {
                nextShardNum += 1;
                // Every split point MUST be exact depth-2 group boundary!
                expect(payload.lo.decode()).toHaveLength(2);
                const rHost = createSqliteHost();
                const rCore = new KeystoneShardCore(sid, rHost.sql, rHost.tx);
                rCore.applySplitCopy(payload, "prop");
                c.commitSplit(sid);
                shards.set(sid, rCore);
                break;
              }
            }
            continue;
          }
          if (step.kind === "put") {
            const k: TupleKey = ["h", groups[step.g]!, slots[step.s]!];
            const kStr = `${step.g}:${step.s}`;
            const exp = step.ttl ? nowMs + 300 : undefined;
            const res = await client.put(
              k,
              step.val,
              exp !== undefined ? { expiresAtMs: exp } : undefined,
            );
            expect(res.swapped).toBe(true);
            const prev = oracle.get(kStr);
            if (prev !== undefined) {
              expect(res.version!).toBeGreaterThan(prev.version);
            }
            oracle.set(kStr, { value: step.val, version: res.version!, expiresAtMs: exp ?? null });
            continue;
          }
          if (step.kind === "rm") {
            const k: TupleKey = ["h", groups[step.g]!, slots[step.s]!];
            const kStr = `${step.g}:${step.s}`;
            const live = liveOf(kStr);
            const res = await client.rm(k);
            expect(res.deleted).toBe(live !== null);
            oracle.delete(kStr);
            continue;
          }
          // tx step
          const gName = groups[step.g]!;
          const k0: TupleKey = ["h", gName, slots[step.s0]!];
          const k1: TupleKey = ["h", gName, slots[step.s1]!];
          const ks0 = `${step.g}:${step.s0}`;
          const ks1 = `${step.g}:${step.s1}`;
          const live0 = liveOf(ks0);
          const check =
            step.mode === 0
              ? { key: k0, ifAbsent: true as const }
              : step.mode === 1
                ? { key: k0, ifExists: true as const }
                : step.mode === 2
                  ? { key: k0, expected: live0?.value ?? 999 }
                  : { key: k0, expectedVersion: live0?.version ?? 999 };
          const shouldPass =
            step.mode === 0 ? live0 === null : step.mode === 1 ? live0 !== null : live0 !== null;
          const res = await client.tx({
            checks: [check],
            ops: [
              { op: "put", key: k0, value: step.val },
              { op: "put", key: k1, value: step.val },
            ],
          });
          expect(res.committed).toBe(shouldPass);
          if (res.committed) {
            expect(res.versions).toHaveLength(2);
            oracle.set(ks0, { value: step.val, version: res.versions[0]!, expiresAtMs: null });
            oracle.set(ks1, { value: step.val, version: res.versions[1]!, expiresAtMs: null });
          } else {
            expect(res.conflict.found).toBe(live0 !== null);
            if (live0 !== null) {
              expect(res.conflict.value).toBe(live0.value);
              expect(res.conflict.version).toBe(live0.version);
            }
          }
        }

        // Verify final state of every key matches oracle AND every group sits on exactly 1 shard!
        for (let g = 0; g < groups.length; g += 1) {
          const owners = new Set<ShardId>();
          for (let s = 0; s < slots.length; s += 1) {
            const k: TupleKey = ["h", groups[g]!, slots[s]!];
            const term = OrderedTerm.encode(k);
            for (const [sid, c] of shards) {
              const m = c.meta();
              if (term.gte(m.lo) && (m.hi === null || term.lt(m.hi))) {
                owners.add(sid);
              }
            }
            const got = await client.get(k);
            const live = liveOf(`${g}:${s}`);
            if (live === null) {
              expect(got).toEqual({ found: false, value: undefined });
            } else {
              expect(got.found).toBe(true);
              if (got.found) {
                expect(got.value).toBe(live.value);
                expect(got.version).toBe(live.version);
              }
            }
          }
          expect(owners.size).toBe(1);
        }
      }),
      { numRuns: 30 },
    );
  });
});
