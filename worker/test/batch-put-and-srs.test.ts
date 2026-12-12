import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import {
  KeystoneRouterCore,
  KeystoneShardDO,
  KeystoneTable,
  type KeystoneServiceEnv,
} from "@keystonedb/server";

describe("SRS optimizations E2E in workerd (batchPut + RAM router stats + 0-watcher skip + coalesced TTL)", () => {
  it("batchPut commits across splits, skips watch_log when 0 watchers, keeps router stats RAM-only, and coalesces TTL alarms", async () => {
    const tableName = `batch-e2e-${crypto.randomUUID()}`;
    const typedEnv = env as KeystoneServiceEnv;
    const db = new KeystoneTable(typedEnv, tableName);

    const baseTtl = Date.now() + 60_000;
    const initial = await db.batchPut([
      { key: ["k", 1], value: { n: 1 } },
      { key: ["k", 2], value: { n: 2 }, options: { expiresAtMs: baseTtl } },
    ]);
    expect(initial).toHaveLength(2);
    expect(initial.every((r) => r.swapped)).toBe(true);
    expect(initial[1]?.expiresAtMs).toBe(baseTtl);

    // Second TTL write 1s earlier (within 5s ttlAlarmCoalesceMs) must NOT pull the alarm earlier.
    const rootStub = typedEnv.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(tableName));
    let firstAlarmAt = 0;
    await runInDurableObject(rootStub, async (_instance, state) => {
      const watchCount = state.storage.sql
        .exec("SELECT COUNT(*) AS cnt FROM keystone_watch_log")
        .one();
      expect(watchCount["cnt"]).toBe(0);
      const alarmRow = state.storage.sql
        .exec(
          "SELECT scheduled_at FROM durability_alarms WHERE channel = 'default' AND name = 'reapTtl' LIMIT 1",
        )
        .one();
      firstAlarmAt = Number(alarmRow["scheduled_at"]);
      expect(firstAlarmAt).toBeGreaterThanOrEqual(baseTtl);
    });

    // 3rd key stays below KEYSTONE_SPLIT_THRESHOLD=4 so root does not auto-split yet.
    await db.put(["k", 3], { n: 3 }, { expiresAtMs: baseTtl - 1_000 });
    await runInDurableObject(rootStub, async (_instance, state) => {
      const alarmRow = state.storage.sql
        .exec(
          "SELECT scheduled_at FROM durability_alarms WHERE channel = 'default' AND name = 'reapTtl' LIMIT 1",
        )
        .one();
      // Coalesced: alarm was NOT pulled earlier onto CRDB's synchronous AlarmManager write path.
      expect(Number(alarmRow["scheduled_at"])).toBe(firstAlarmAt);
    });

    // Force split on root, then batchPut keys spanning both halves + a failing CAS.
    const notice = await rootStub.splitNow(undefined, tableName);
    expect(notice).not.toBeNull();
    const afterSplit = await db.batchPut([
      { key: ["k", 1], value: { n: 10 }, options: { ifAbsent: true } },
      { key: ["k", 0], value: { n: 0 } },
      { key: ["k", 9], value: { n: 9 } },
    ]);
    expect(afterSplit[0]?.swapped).toBe(false);
    expect(afterSplit[1]).toMatchObject({ swapped: true, value: { n: 0 } });
    expect(afterSplit[2]).toMatchObject({ swapped: true, value: { n: 9 } });

    expect(await db.get(["k", 0])).toMatchObject({ found: true, value: { n: 0 } });
    expect(await db.get(["k", 9])).toMatchObject({ found: true, value: { n: 9 } });

    // Trigger stats push to router and verify router SQLite stats table stays empty (RAM-only).
    await rootStub.reportStats(tableName);
    const routerNs = typedEnv.KEYSTONE_ROUTER;
    expect(routerNs).toBeDefined();
    if (routerNs !== undefined) {
      const routerStub = routerNs.getByName(KeystoneRouterCore.nameFor(tableName));
      await runInDurableObject(routerStub, async (_instance, state) => {
        const persistedStats = state.storage.sql
          .exec("SELECT COUNT(*) AS cnt FROM keystone_shard_stats")
          .one();
        expect(persistedStats["cnt"]).toBe(0);
      });
    }

    const stats = await db.stats();
    expect(stats.routeCount).toBeGreaterThanOrEqual(2);
    expect(stats.totalRows).toBeGreaterThanOrEqual(2);

    // Clean up physical alarm before workerd test teardown.
    await runInDurableObject(rootStub, async (_instance, state) => {
      await state.storage.deleteAlarm();
    });
    if (notice !== null) {
      const rightStub = env.KEYSTONE_SHARD.get(
        env.KEYSTONE_SHARD.idFromString(notice.rightShardId),
      );
      await runInDurableObject(rightStub, async (_instance, state) => {
        await state.storage.deleteAlarm();
      });
    }
  });
});
