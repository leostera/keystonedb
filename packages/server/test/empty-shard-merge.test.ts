import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
} from "@keystonedb/shared";
import { IsolateRouteCache } from "@keystonedb/client";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.js";

function createSqliteHost(): {
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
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
  let depth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      const sp = `sp_${depth}`;
      depth += 1;
      db.exec(depth === 1 ? "BEGIN IMMEDIATE" : `SAVEPOINT ${sp}`);
      try {
        const res = fn();
        db.exec(depth === 1 ? "COMMIT" : `RELEASE SAVEPOINT ${sp}`);
        return res;
      } catch (err) {
        db.exec(depth === 1 ? "ROLLBACK" : `ROLLBACK TO SAVEPOINT ${sp}; RELEASE SAVEPOINT ${sp}`);
        throw err;
      } finally {
        depth -= 1;
      }
    },
  };
  return { sql, tx };
}

function makeShard(idHex: string): KeystoneShardCore {
  const { sql, tx } = createSqliteHost();
  return new KeystoneShardCore(ShardId.parse(idHex), sql, tx);
}

describe("Zero-Copy Empty-Shard Reclamation (B-link Merge)", () => {
  test("3-phase merge retires empty right shard, advances Lamport clock, prevents ping-pong, and updates router + isolate cache", () => {
    const idL = ShardId.parse("a".repeat(64));
    const idR = ShardId.parse("b".repeat(64));
    const table = TableName.parse("merge_test");

    const shardL = makeShard(idL);
    const shardR = makeShard(idR);
    const routerHost = createSqliteHost();
    const router = new KeystoneRouterCore(idL, routerHost.sql, routerHost.tx);

    shardL.initRoot(table);
    shardL.put(OrderedTerm.encode(["k", 1]), EncodedValue.encode({ v: 1 }));
    shardL.put(OrderedTerm.encode(["k", 2]), EncodedValue.encode({ v: 2 }));
    shardL.put(OrderedTerm.encode(["k", 3]), EncodedValue.encode({ v: 3 }));
    shardL.put(OrderedTerm.encode(["k", 4]), EncodedValue.encode({ v: 4 }));

    // Split L -> L + R at ["k", 3]
    const splitMid = OrderedTerm.encode(["k", 3]);
    const payload = shardL.beginSplit(idR, splitMid)!;
    expect(payload).not.toBeNull();
    expect(shardR.applySplitCopy(payload, table).applied).toBe(true);
    const splitNotice = shardL.commitSplit(idR)!;
    router.applyNotice(splitNotice);
    expect(router.snapshot().length).toBe(2);

    // Delete all keys on R (advancing R's Lamport clock strictly past L's)
    shardR.put(OrderedTerm.encode(["k", 3]), EncodedValue.encode({ v: 30 }));
    shardR.put(OrderedTerm.encode(["k", 3]), EncodedValue.encode({ v: 31 }));
    shardR.rm(OrderedTerm.encode(["k", 3]));
    shardR.rm(OrderedTerm.encode(["k", 4]));
    expect(shardR.rowCount()).toBe(0);
    const clockRBeforeMerge = shardR.versionClock();
    expect(clockRBeforeMerge).toBeGreaterThan(shardL.versionClock());

    // Router RAM candidate discovery respects cooldown with 0 SQLite writes
    router.reportStats({
      shardId: idL,
      lo: OrderedTerm.EMPTY,
      hi: splitMid,
      status: "active",
      rowCount: 2,
      liveBytes: 64,
      rps: 0,
      epoch: StatsEpoch.parse(1),
      seq: StatsSeq.parse(1),
      updatedAtMs: 1_000,
    });
    router.reportStats({
      shardId: idR,
      lo: splitMid,
      hi: null,
      status: "active",
      rowCount: 0,
      liveBytes: 0,
      rps: 0,
      epoch: StatsEpoch.parse(0),
      seq: StatsSeq.parse(1),
      updatedAtMs: 1_000,
    });
    expect(router.findMergeCandidate(5_000, 10_000)).toBeNull();
    expect(router.findMergeCandidate(20_000, 10_000)).toEqual({
      leftShardId: idL,
      rightShardId: idR,
      mergedKey: splitMid,
    });

    // Phase 0 on L: enter `merging`
    const began = shardL.beginMerge()!;
    expect(began.rightShardId).toBe(idR);
    expect(began.rightLo.equals(splitMid)).toBe(true);

    // While L is `merging`, writes in [lo, hi) stay 100% online!
    const liveLeftPut = shardL.put(OrderedTerm.encode(["k", 1]), EncodedValue.encode({ v: 11 }));
    expect(liveLeftPut.ok && liveLeftPut.swapped).toBe(true);

    // Phase 1 on R: retire R (idempotent!)
    const retired1 = shardR.retireIfEmpty(splitMid, idL);
    expect(retired1.retired).toBe(true);
    const retired2 = shardR.retireIfEmpty(splitMid, idL);
    expect(retired2).toEqual(retired1);

    // Stale client probing retired R gets MOVED -> L; probing L while still `merging` gets RETRY (no ping-pong!)
    const probeR = shardR.get(OrderedTerm.encode(["k", 3]));
    expect(probeR).toEqual({
      ok: false,
      code: "MOVED",
      splitKey: splitMid,
      rightShardId: idL,
    });
    const probeLMerging = shardL.get(OrderedTerm.encode(["k", 3]));
    expect(probeLMerging).toEqual({ ok: false, code: "RETRY" });

    // Phase 2 on L: commit merge (0 rows copied, clock strictly > R's clock)
    if (!retired1.retired) throw new Error("expected retired");
    const mergeNotice = shardL.commitMerge(
      idR,
      retired1.newHi,
      retired1.newRightShardId,
      retired1.rightVersionClock,
    )!;
    expect(mergeNotice).not.toBeNull();
    expect(shardL.meta().status).toBe("active");
    expect(shardL.meta().hi).toBeNull();
    expect(shardL.meta().rightShardId).toBeNull();
    expect(shardL.versionClock()).toBeGreaterThan(clockRBeforeMerge);

    // Phase 3 on Router: remove R's route
    expect(router.applyMergeNotice(mergeNotice)).toBe(true);
    expect(router.snapshot()).toEqual([{ splitKey: OrderedTerm.EMPTY, shardId: idL }]);

    // Stale IsolateRouteCache receiving MOVED from retired R removes R and routes directly to L!
    const cache = new IsolateRouteCache(idL);
    cache.learn(splitMid, idR);
    expect(cache.lookup(OrderedTerm.encode(["k", 3])).shardId).toBe(idR);
    expect(cache.learnRedirect(idR, splitMid, idL)).toBe(true);
    expect(cache.size()).toBe(1);
    expect(cache.lookup(OrderedTerm.encode(["k", 3])).shardId).toBe(idL);

    // New writes in reclaimed keyspace succeed on L with strictly monotonic version > R's clock!
    const reclaimedPut = shardL.put(OrderedTerm.encode(["k", 3]), EncodedValue.encode({ v: 300 }));
    expect(reclaimedPut.ok && reclaimedPut.swapped).toBe(true);
    if (reclaimedPut.ok) {
      expect(reclaimedPut.version).toBeGreaterThan(clockRBeforeMerge);
    }
  });

  test("refuses retiring non-empty KV, non-empty outbox, or pending blob GC, and aborts cleanly on L", () => {
    const idL = ShardId.parse("c".repeat(64));
    const idR = ShardId.parse("d".repeat(64));
    const table = TableName.parse("merge_abort_test");

    const shardL = makeShard(idL);
    const shardR = makeShard(idR);
    shardL.initRoot(table);
    shardL.put(OrderedTerm.encode(["k", 1]), EncodedValue.encode({ v: 1 }));
    shardL.put(OrderedTerm.encode(["k", 2]), EncodedValue.encode({ v: 2 }));

    const mid = OrderedTerm.encode(["k", 2]);
    const payload = shardL.beginSplit(idR, mid)!;
    shardR.applySplitCopy(payload, table);
    shardL.commitSplit(idR);

    // Non-empty KV on R -> retireIfEmpty returns false -> L aborts merge back to active
    expect(shardL.beginMerge()).not.toBeNull();
    expect(shardR.retireIfEmpty(mid, idL)).toEqual({ retired: false });
    expect(shardL.abortMerge()).toBe(true);
    expect(shardL.meta().status).toBe("active");

    // Empty KV, but un-drained outbox -> refuses retire!
    shardR.rm(OrderedTerm.encode(["k", 2]), undefined, { recordOutbox: true });
    expect(shardR.rowCount()).toBe(0);
    expect(shardR.outboxCount()).toBe(1);
    expect(shardR.retireIfEmpty(mid, idL)).toEqual({ retired: false });
    const outbox = shardR.readOutbox(10);
    shardR.ackOutbox(outbox.map((e) => e.seq));

    // Pending blob GC -> refuses retire!
    shardR.recordPendingBlob("ks-blob/t/pending-1", 99_999);
    expect(shardR.retireIfEmpty(mid, idL)).toEqual({ retired: false });
    shardR.ackBlobGc(["ks-blob/t/pending-1"]);

    // Once truly quiescent (0 KV, 0 outbox, 0 blob GC), retire succeeds!
    const ok = shardR.retireIfEmpty(mid, idL);
    expect(ok.retired).toBe(true);
    if (ok.retired) {
      expect(ok.rightVersionClock).toBeGreaterThanOrEqual(LamportVersion.parse(1));
    }
  });
});
