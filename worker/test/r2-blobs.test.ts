import { KeystoneShardDO } from "@keystonedb/server";
import { fromWireOutboxEntry } from "@keystonedb/shared";
import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vite-plus/test";

interface BlobTestEnv {
  KEYSTONE: NonNullable<typeof env.KEYSTONE>;
  KEYSTONE_SHARD: DurableObjectNamespace<KeystoneShardDO>;
  KEYSTONE_BLOBS: R2Bucket;
}

const typedEnv = env as unknown as BlobTestEnv;

async function listR2Keys(prefix: string): Promise<string[]> {
  const listed = await typedEnv.KEYSTONE_BLOBS.list({ prefix });
  return listed.objects.map((o) => o.key);
}

describe("R2 large-value blob offloading (workerd + Miniflare R2)", () => {
  it("keeps small values inline and offloads large values (>= 8 KiB) transparently across get/batchGet/scan/CAS/rm/GC", async () => {
    const table = "r2-blobs-crud";
    const prefix = `ks-blob/${encodeURIComponent(table)}/`;
    using handle = typedEnv.KEYSTONE.open(table);

    // Small value stays inline: 0 R2 objects created
    await handle.put(["doc", "small"], { size: "tiny", data: "hello" });
    expect(await listR2Keys(prefix)).toEqual([]);

    // Large value (~12 KiB) offloads to R2
    const largeV1 = { size: "large-v1", body: "A".repeat(12_000) };
    const put1 = await handle.put(["doc", "big"], largeV1);
    expect(put1.swapped).toBe(true);
    expect(put1.value).toEqual(largeV1);

    const keysAfterPut1 = await listR2Keys(prefix);
    expect(keysAfterPut1.length).toBe(1);

    // SQLite row stores compact BlobRef (< 256 bytes), not 12 KiB!
    const rootStub = typedEnv.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
    await runInDurableObject(rootStub, (_instance, state) => {
      const row = state.storage.sql
        .exec<{ len: number }>("SELECT MAX(length(value)) AS len FROM keystone_kv")
        .one();
      expect(row.len).toBeLessThan(256);
    });

    // Transparent hydration on get, batchGet, scan
    const got = await handle.get(["doc", "big"]);
    expect(got.found).toBe(true);
    expect(got.value).toEqual(largeV1);

    const batchGot = await handle.batchGet([
      ["doc", "small"],
      ["doc", "big"],
      ["doc", "missing"],
    ]);
    expect(batchGot[0]).toMatchObject({ found: true, value: { size: "tiny", data: "hello" } });
    expect(batchGot[1]).toMatchObject({ found: true, value: largeV1 });
    expect(batchGot[2]).toMatchObject({ found: false });

    const scanned = await handle.scan(["doc"]);
    expect(scanned.entries).toEqual([
      { key: ["doc", "big"], value: largeV1 },
      { key: ["doc", "small"], value: { size: "tiny", data: "hello" } },
    ]);

    // CAS mismatch against large value fails and marks pre-uploaded blob for GC
    const largeV2 = { size: "large-v2", body: "B".repeat(12_000) };
    const wrongExpected = { size: "wrong", body: "Z".repeat(12_000) };
    const casMiss = await handle.put(["doc", "big"], largeV2, { expected: wrongExpected });
    expect(casMiss.swapped).toBe(false);
    expect(casMiss.value).toEqual(largeV1);

    // Running GC (or the already-fired gcBlobs alarm) deletes the uncommitted pending blob!
    const gcAfterMiss = await rootStub.gcBlobs(Date.now() + 100);
    expect(gcAfterMiss.remainingCount).toBe(0);
    expect(await listR2Keys(prefix)).toEqual(keysAfterPut1);

    // CAS match overwrites largeV1 with largeV2 and returns hydrated previous
    const casHit = await handle.put(["doc", "big"], largeV2, { expected: largeV1 });
    expect(casHit.swapped).toBe(true);
    expect(casHit.previous).toEqual(largeV1);
    expect(casHit.value).toEqual(largeV2);
    expect((await listR2Keys(prefix)).length).toBeGreaterThanOrEqual(1);

    // After grace period, GC deletes retired v1 blob while v2 remains intact
    const gcAfterSwap = await rootStub.gcBlobs(Date.now() + 1_000);
    expect(gcAfterSwap.remainingCount).toBe(0);
    expect((await listR2Keys(prefix)).length).toBe(1);
    expect((await handle.get(["doc", "big"])).value).toEqual(largeV2);

    // rm with matching expected value deletes & returns hydrated previous, then GC cleans R2
    const rmRes = await handle.rm(["doc", "big"], { expected: largeV2 });
    expect(rmRes.deleted).toBe(true);
    expect(rmRes.previous).toEqual(largeV2);

    const gcAfterRm = await rootStub.gcBlobs(Date.now() + 2_000);
    expect(gcAfterRm.remainingCount).toBe(0);
    expect(await listR2Keys(prefix)).toEqual([]);
  });

  it("respects outbox pin so retired R2 blobs stay readable until outbox is drained", async () => {
    const table = "r2-blobs-outbox";
    const prefix = `ks-blob/${encodeURIComponent(table)}/`;
    using handle = typedEnv.KEYSTONE.open(table);
    const rootStub = typedEnv.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

    const v1 = { kind: "outbox-v1", payload: "X".repeat(10_000) };
    await handle.put(["ev", 1], v1, { recordOutbox: true });
    await handle.rm(["ev", 1], { recordOutbox: true });

    // Even far in the future, GC must NOT delete v1 while outbox still has undrained entries!
    const gcPinned = await rootStub.gcBlobs(Date.now() + 60_000);
    expect(gcPinned.blockedByOutbox).toBe(true);
    expect(gcPinned.deletedCount).toBe(0);
    expect((await listR2Keys(prefix)).length).toBe(1);

    // readOutbox hydrates the full 10 KiB payload from R2!
    const rootShardId = typedEnv.KEYSTONE_SHARD.idFromName(
      KeystoneShardDO.rootName(table),
    ).toString();
    const wireEvents = await handle.readOutbox(rootShardId, 10);
    const events = wireEvents.map(fromWireOutboxEntry);
    expect(events.length).toBe(2);
    expect(events[0]?.op).toBe("put");
    expect(events[0]?.value?.decode()).toEqual(v1);
    expect(events[1]?.op).toBe("rm");
    expect(events[1]?.value).toBeNull();

    // Once acked, GC (automatic alarm or explicit call) cleanly deletes the retired blob!
    await handle.ackOutbox(
      rootShardId,
      events.map((e) => e.seq),
    );
    const gcUnpinned = await rootStub.gcBlobs(Date.now() + 60_000);
    expect(gcUnpinned.blockedByOutbox).toBe(false);
    expect(gcUnpinned.remainingCount).toBe(0);
    expect(await listR2Keys(prefix)).toEqual([]);
  });

  it("survives shard splits zero-copy and cleans up blobs on dropTable and TTL reap", async () => {
    const table = "r2-blobs-split-drop";
    const prefix = `ks-blob/${encodeURIComponent(table)}/`;
    using handle = typedEnv.KEYSTONE.open(table);

    // Write 6 large rows (test split threshold = 4 -> triggers shard split!)
    const expectedEntries: Array<{ key: [string, number]; value: { idx: number; blob: string } }> =
      [];
    for (let i = 1; i <= 6; i += 1) {
      const value = { idx: i, blob: String(i).repeat(10_000) };
      expectedEntries.push({ key: ["item", i], value });
      await handle.put(["item", i], value);
    }

    // Force split explicitly to guarantee multi-shard layout
    const rootStub = typedEnv.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
    await rootStub.splitNow(undefined, table);

    // All 6 large rows read cleanly across both shards!
    const scanned = await handle.scan(["item"]);
    expect(scanned.entries).toEqual(expectedEntries);
    expect((await listR2Keys(prefix)).length).toBe(6);

    // dropTable deletes all rows across shards AND cleans up all 6 R2 blobs!
    const dropped = await handle.dropTable();
    expect(dropped.deletedRows).toBe(6);
    expect(await listR2Keys(prefix)).toEqual([]);

    // TTL expiry of a large value retires and cleans up its R2 blob too
    const ttlVal = { ttl: true, body: "T".repeat(10_000) };
    await handle.put(["ephemeral", 1], ttlVal, { ttlMs: 10 });
    expect((await listR2Keys(prefix)).length).toBe(1);
    await rootStub.reapExpired(Date.now() + 1_000);
    const gcAfterTtl = await rootStub.gcBlobs(Date.now() + 2_000);
    expect(gcAfterTtl.remainingCount).toBe(0);
    expect(await listR2Keys(prefix)).toEqual([]);
  });
});
