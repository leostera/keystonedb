import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  EncodedValue,
  OrderedTerm,
  ShardId,
  TableName,
  decodeBlobRef,
  encodeBlobRef,
  isBlobRefBytes,
  sha256Hex,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
} from "@keystonedb/shared";
import { KeystoneShardCore } from "../src/core.js";

function makeCore(shardId = "0".repeat(64), initRoot = true): KeystoneShardCore {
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
  const txHost: KeystoneTransactionHost = {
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
  const core = new KeystoneShardCore(ShardId.parse(shardId), sql, txHost);
  if (initRoot) {
    core.initRoot(TableName.parse("blobs_test"));
  }
  return core;
}

describe("R2 BlobRef encoding and KeystoneShardCore GC tracking", () => {
  test("encodeBlobRef / decodeBlobRef round-trips and never collides with JSON bytes", async () => {
    const inline = EncodedValue.encode({ hello: "world", n: 42 });
    expect(inline.isBlobRef()).toBe(false);
    expect(inline.asBlobRef()).toBeNull();
    expect(isBlobRefBytes(inline.toBytes())).toBe(false);

    const digest = await sha256Hex(inline.toBytes());
    const ref = { key: "ks-blob/t/uuid-1", size: inline.byteLength, sha256: digest };
    const encodedRefBytes = encodeBlobRef(ref);
    expect(encodedRefBytes[0]).toBe(0x00);
    expect(isBlobRefBytes(encodedRefBytes)).toBe(true);
    expect(decodeBlobRef(encodedRefBytes)).toEqual(ref);

    const stored = EncodedValue.parseStored(encodedRefBytes);
    expect(stored.isBlobRef()).toBe(true);
    expect(stored.asBlobRef()).toEqual(ref);
  });

  test("pending -> committed -> retired lifecycle + outbox pin + CAS via expectedSha256", async () => {
    const core = makeCore();
    const k = OrderedTerm.encode(["doc", "1"]);
    const raw1 = EncodedValue.encode({ body: "A".repeat(100) });
    const sha1 = await sha256Hex(raw1.toBytes());
    const ref1 = EncodedValue.fromBlobRef({
      key: "ks-blob/blobs_test/b1",
      size: raw1.byteLength,
      sha256: sha1,
    });

    // Step 1: record pending before R2 upload
    core.recordPendingBlob("ks-blob/blobs_test/b1", 10_000);
    expect(core.pendingBlobGcCount()).toBe(1);

    // Step 2: commit put -> pending intent atomically removed
    const put1 = core.put(k, ref1, undefined, { nowMs: 1_000 });
    expect(put1.ok && put1.swapped).toBe(true);
    expect(core.pendingBlobGcCount()).toBe(0);

    // Step 3: CAS mismatch with wrong expectedSha256 fails cleanly
    const rawWrong = EncodedValue.encode({ body: "WRONG".repeat(20) });
    const shaWrong = await sha256Hex(rawWrong.toBytes());
    const casMiss = core.put(k, EncodedValue.encode({ small: true }), rawWrong, {
      expectedSha256: shaWrong,
      nowMs: 1_500,
    });
    expect(casMiss.ok && !casMiss.swapped).toBe(true);

    // Step 4: CAS match with matching expectedSha256 overwrites & retires b1
    const raw2 = EncodedValue.encode({ body: "B".repeat(100) });
    const sha2 = await sha256Hex(raw2.toBytes());
    const ref2 = EncodedValue.fromBlobRef({
      key: "ks-blob/blobs_test/b2",
      size: raw2.byteLength,
      sha256: sha2,
    });
    core.recordPendingBlob("ks-blob/blobs_test/b2", 12_000);
    const casHit = core.put(k, ref2, raw1, {
      expectedSha256: sha1,
      nowMs: 2_000,
      blobRetireGraceMs: 500,
    });
    expect(casHit.ok && casHit.swapped).toBe(true);
    expect(core.pendingBlobGcCount()).toBe(1);

    // Not due yet before 2_500
    expect(core.readDueBlobGc(2_499, 10, true)).toEqual([]);
    // Blocked when includeRetired=false (outbox pin)
    expect(core.readDueBlobGc(2_600, 10, false)).toEqual([]);
    // Due when includeRetired=true
    const due = core.readDueBlobGc(2_600, 10, true);
    expect(due).toEqual([
      { r2Key: "ks-blob/blobs_test/b1", state: "retired", deleteAfterMs: 2_500 },
    ]);
    core.ackBlobGc(["ks-blob/blobs_test/b1"]);
    expect(core.pendingBlobGcCount()).toBe(0);

    // Step 5: rm with expectedSha256 deletes & retires b2
    const rmRes = core.rm(k, raw2, {
      expectedSha256: sha2,
      nowMs: 3_000,
      blobRetireGraceMs: 200,
    });
    expect(rmRes.ok && rmRes.deleted).toBe(true);
    expect(core.readDueBlobGc(3_200, 10, true)).toEqual([
      { r2Key: "ks-blob/blobs_test/b2", state: "retired", deleteAfterMs: 3_200 },
    ]);
  });

  test("rmRange, reapExpired, tx, and dropShard retire BlobRefs", async () => {
    const core = makeCore();
    const mkRef = async (id: string, body: string) => {
      const raw = EncodedValue.encode({ body });
      return EncodedValue.fromBlobRef({
        key: `ks-blob/blobs_test/${id}`,
        size: raw.byteLength,
        sha256: await sha256Hex(raw.toBytes()),
      });
    };

    // Expired row -> reapExpired retires it
    core.put(OrderedTerm.encode(["a", 1]), await mkRef("exp1", "x".repeat(50)), undefined, {
      nowMs: 1_000,
      expiresAtMs: 1_500,
    });
    const reaped = core.reapExpired(2_000, 10, { blobRetireGraceMs: 100 });
    expect(reaped.reaped.length).toBe(1);
    expect(core.readDueBlobGc(2_100, 10, true).map((e) => e.r2Key)).toEqual([
      "ks-blob/blobs_test/exp1",
    ]);
    core.ackBlobGc(["ks-blob/blobs_test/exp1"]);

    // rmRange retires blobs in range
    core.put(OrderedTerm.encode(["b", 1]), await mkRef("rng1", "y".repeat(50)), undefined, {
      nowMs: 3_000,
    });
    core.put(OrderedTerm.encode(["b", 2]), await mkRef("rng2", "z".repeat(50)), undefined, {
      nowMs: 3_000,
    });
    const rr = core.rmRange(
      OrderedTerm.encode(["b", 1]).toCursor(),
      OrderedTerm.encode(["b", 3]).toCursor(),
      10,
      { nowMs: 3_500, blobRetireGraceMs: 100 },
    );
    expect(rr.ok && rr.deleted === 2).toBe(true);
    expect(
      core
        .readDueBlobGc(3_600, 10, true)
        .map((e) => e.r2Key)
        .sort(),
    ).toEqual(["ks-blob/blobs_test/rng1", "ks-blob/blobs_test/rng2"]);
    core.ackBlobGc(["ks-blob/blobs_test/rng1", "ks-blob/blobs_test/rng2"]);

    // dropShard retires remaining blobs immediately (delete_after_ms = now)
    core.put(OrderedTerm.encode(["c", 1]), await mkRef("drop1", "d".repeat(50)), undefined, {
      nowMs: 4_000,
    });
    const dropped = core.dropShard(5_000);
    expect(dropped.ok && dropped.deletedRows === 1).toBe(true);
    expect(core.readDueBlobGc(5_000, 10, true).map((e) => e.r2Key)).toEqual([
      "ks-blob/blobs_test/drop1",
    ]);
  });

  test("shard split transfers retired blob GC ownership for moved outbox-pinned blobs to right shard", async () => {
    const idL = ShardId.parse("a".repeat(64));
    const idR = ShardId.parse("b".repeat(64));
    const coreL = makeCore(idL, true);
    const coreR = makeCore(idR, false);
    coreL.enableOutbox();

    const mkRef = async (id: string, body: string) => {
      const raw = EncodedValue.encode({ body });
      return EncodedValue.fromBlobRef({
        key: `ks-blob/blobs_test/${id}`,
        size: raw.byteLength,
        sha256: await sha256Hex(raw.toBytes()),
      });
    };

    const kLeft = OrderedTerm.encode(["a", 1]);
    const kRight = OrderedTerm.encode(["z", 1]);
    const refOld = await mkRef("old-right", "o".repeat(64));
    const refNew = await mkRef("new-right", "n".repeat(64));

    // Write left key + right blob key, then overwrite right blob key while outbox is undrained.
    coreL.put(kLeft, EncodedValue.encode({ v: "left" }), undefined, { nowMs: 1_000 });
    coreL.put(kRight, refOld, undefined, { nowMs: 1_000 });
    coreL.put(kRight, refNew, undefined, { nowMs: 1_100, blobRetireGraceMs: 100 });

    // Split between kLeft and kRight: right key + its undrained outbox move to R.
    const split = coreL.beginSplit(idR, kRight);
    expect(split).not.toBeNull();
    if (split === null) return;

    // Split payload must carry the retired blob GC row pinned by the moved outbox entry.
    expect(split.blobGc?.map((e) => e.r2Key)).toEqual(["ks-blob/blobs_test/old-right"]);

    coreR.applySplitCopy(split);
    coreL.commitSplit();

    // Drain L's remaining outbox: L MUST NOT have old-right in its due blob GC list!
    const lOutbox = coreL.readOutbox(10);
    coreL.ackOutbox(lOutbox.map((e) => e.seq));
    expect(coreL.outboxCount()).toBe(0);
    expect(coreL.readDueBlobGc(10_000, 10, coreL.outboxCount() === 0)).toEqual([]);

    // On R, old-right is still pinned while R's outbox is undrained (gcBlobs passes allowRetired = outboxCount() === 0).
    expect(coreR.outboxCount()).toBeGreaterThan(0);
    expect(coreR.readDueBlobGc(10_000, 10, coreR.outboxCount() === 0)).toEqual([]);

    // Once R's outbox drains, R cleanly reclaims old-right!
    const rOutbox = coreR.readOutbox(10);
    coreR.ackOutbox(rOutbox.map((e) => e.seq));
    expect(coreR.outboxCount()).toBe(0);
    expect(coreR.readDueBlobGc(10_000, 10, coreR.outboxCount() === 0).map((e) => e.r2Key)).toEqual([
      "ks-blob/blobs_test/old-right",
    ]);
  });
});
