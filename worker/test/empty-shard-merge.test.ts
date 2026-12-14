import { KeystoneShardDO } from "@keystonedb/server";
import { env } from "cloudflare:test";
import { describe, expect, it } from "vite-plus/test";

interface MergeTestEnv {
  KEYSTONE: NonNullable<typeof env.KEYSTONE>;
  KEYSTONE_SHARD: DurableObjectNamespace<KeystoneShardDO>;
}

const typedEnv = env as unknown as MergeTestEnv;

describe("Zero-Copy Empty-Shard Reclamation (workerd end-to-end)", () => {
  it("reclaims empty non-root shards back into left predecessor with 0 data loss and stale-cache redirect safety", async () => {
    const table = "empty-shard-merge-e2e";
    using handle = typedEnv.KEYSTONE.open(table);
    using staleHandle = typedEnv.KEYSTONE.open(table);

    // Populate 12 keys and force splits so we have multiple shards
    for (let i = 1; i <= 12; i += 1) {
      await handle.put(["row", i], { i });
    }
    const rootStub = typedEnv.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
    const notice1 = await rootStub.splitNow(undefined, table);
    expect(notice1).not.toBeNull();
    if (notice1 !== null) {
      const rightStub = typedEnv.KEYSTONE_SHARD.get(
        typedEnv.KEYSTONE_SHARD.idFromString(notice1.rightShardId),
      );
      await rightStub.splitNow(undefined, table);
    }

    // Warm staleHandle's isolate route cache BEFORE merge
    expect((await staleHandle.get(["row", 12])).value).toEqual({ i: 12 });
    const statsBefore = await handle.stats();
    expect(statsBefore.routeCount).toBeGreaterThanOrEqual(2);

    // Delete rows 2..12 so ONLY root shard retains ["row", 1] and every non-root shard is empty
    const rmKeys: [string, number][] = [];
    for (let i = 2; i <= 12; i += 1) {
      rmKeys.push(["row", i]);
    }
    const rmResults = await handle.batchRm(rmKeys);
    expect(rmResults.filter((r) => r.deleted).length).toBe(11);
    expect((await handle.count(["row"])).count).toBe(1);

    // Reclaim any remaining empty non-root shards zero-copy back into root!
    // (Note: background reportStats piggybacking may already have reclaimed some empty shards!)
    const reclaimed = await handle.reclaimEmptyShards();
    expect(reclaimed.reclaimedCount).toBeGreaterThanOrEqual(1);

    const statsAfter = await handle.stats();
    expect(statsAfter.routeCount).toBe(1);

    // Stale handle with pre-merge cached route to retired R redirects seamlessly to L!
    expect((await staleHandle.get(["row", 12])).found).toBe(false);
    const putReclaimed = await staleHandle.put(["row", 12], { i: 12, reborn: true });
    expect(putReclaimed.swapped).toBe(true);
    expect((await handle.get(["row", 12])).value).toEqual({ i: 12, reborn: true });

    // Asc scan, desc scan, and count all match exact oracle!
    const asc = await handle.scan(["row"]);
    expect(asc.entries).toEqual([
      { key: ["row", 1], value: { i: 1 } },
      { key: ["row", 12], value: { i: 12, reborn: true } },
    ]);
    const desc = await handle.scan(["row"], { direction: "desc" });
    expect(desc.entries).toEqual([...asc.entries].reverse());
    expect((await handle.count(["row"])).count).toBe(2);
  });
});
