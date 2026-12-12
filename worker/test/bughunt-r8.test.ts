import { env, runInDurableObject } from "cloudflare:test";
import { expect, test } from "vitest";
import { EncodedValue, OrderedTerm } from "@keystonedb/shared";
import { KeystoneShardDO } from "@keystonedb/server";

test("workerd R8: put/batchPut/tx with TTL arm reapTtl BEFORE committing keystone_kv (no stranded TTL rows on alarm failure)", async () => {
  const table = "r8-ttl-alarm-before-write";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const shardInternal = shard as unknown as {
      alarms: { reapTtl: (at: number) => Promise<void> };
    };
    const origAlarms = shardInternal.alarms;

    // Inject transient alarm storage failure (same fault mode Norns injects on getAlarm/setAlarm).
    let failAlarm = true;
    shardInternal.alarms = {
      reapTtl: async (at: number) => {
        if (failAlarm) {
          throw new Error("injected setAlarm failure");
        }
        return origAlarms.reapTtl(at);
      },
    };

    try {
      const expiry = Date.now() + 30_000;
      const kPut = OrderedTerm.encode(["ttl", "put"]).toBytes();
      const kBatch = OrderedTerm.encode(["ttl", "batch"]).toBytes();
      const kTx = OrderedTerm.encode(["ttl", "tx"]).toBytes();
      const val = EncodedValue.encode({ ok: true }).toBytes();

      // 1. put() with TTL MUST fail without committing the row into keystone_kv.
      let putThrew = false;
      try {
        await shard.put(kPut, val, undefined, table, undefined, undefined, undefined, expiry);
      } catch {
        putThrew = true;
      }
      expect(putThrew).toBe(true);
      expect(
        state.storage.sql
          .exec("SELECT COUNT(*) AS cnt FROM keystone_kv WHERE expires_at_ms IS NOT NULL")
          .one()["cnt"],
      ).toBe(0);

      // 2. batchPut() with TTL MUST fail without committing any row into keystone_kv.
      let batchThrew = false;
      try {
        await shard.batchPut([{ key: kBatch, value: val, expiresAtMs: expiry }], table);
      } catch {
        batchThrew = true;
      }
      expect(batchThrew).toBe(true);
      expect(
        state.storage.sql
          .exec("SELECT COUNT(*) AS cnt FROM keystone_kv WHERE expires_at_ms IS NOT NULL")
          .one()["cnt"],
      ).toBe(0);

      // 3. tx() with TTL MUST fail without committing any row into keystone_kv.
      let txThrew = false;
      try {
        await shard.tx(kTx, [], [{ op: "put", key: kTx, value: val, expiresAtMs: expiry }], table);
      } catch {
        txThrew = true;
      }
      expect(txThrew).toBe(true);
      expect(
        state.storage.sql
          .exec("SELECT COUNT(*) AS cnt FROM keystone_kv WHERE expires_at_ms IS NOT NULL")
          .one()["cnt"],
      ).toBe(0);

      // 4. Once alarm storage recovers, all 3 succeed AND reapTtl alarm is armed (no poisoned cache!).
      failAlarm = false;
      const putOk = await shard.put(
        kPut,
        val,
        undefined,
        table,
        undefined,
        undefined,
        undefined,
        expiry,
      );
      expect(putOk.ok).toBe(true);
      const alarmRow = state.storage.sql
        .exec("SELECT scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
        .toArray();
      expect(alarmRow.length).toBe(1);
      const nativeAlarm = await state.storage.getAlarm();
      expect(nativeAlarm).not.toBeNull();

      await state.storage.deleteAlarm();
    } finally {
      shardInternal.alarms = origAlarms;
    }
  });
});

test("workerd R8: already-due persisted reapTtl alarm does not suppress re-arming a newer TTL write", async () => {
  const table = "r8-ttl-already-due";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const now = Date.now();
    const k1 = OrderedTerm.encode(["ttl", "k1"]).toBytes();
    const k2 = OrderedTerm.encode(["ttl", "k2"]).toBytes();
    const val = EncodedValue.encode({ ok: true }).toBytes();

    await shard.put(k1, val, undefined, table, undefined, undefined, undefined, now + 500);
    // Simulate an overdue persisted reapTtl row (scheduled_at <= now).
    state.storage.sql.exec(
      "UPDATE durability_alarms SET scheduled_at = ? WHERE name = 'reapTtl'",
      now - 5_000,
    );
    await state.storage.deleteAlarm();
    // Clear RAM deadline cache to simulate cold wake / concurrent reap.
    (shard as unknown as { scheduledTtlDeadlineMs: number | null }).scheduledTtlDeadlineMs = null;

    // Now write k2 with a future TTL -> MUST re-arm durability_alarms + native DO alarm!
    const futureExpiry = now + 20_000;
    const res = await shard.put(
      k2,
      val,
      undefined,
      table,
      undefined,
      undefined,
      undefined,
      futureExpiry,
    );
    expect(res.ok).toBe(true);
    const nativeAlarm = await state.storage.getAlarm();
    expect(nativeAlarm).not.toBeNull();

    await state.storage.deleteAlarm();
  });
});

test("workerd R8: enqueueRouterNotice handles DuplicateDurablePayloadError cleanly on split retry", async () => {
  const table = "r8-dup-notice-payload";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const k1 = OrderedTerm.encode(["a"]).toBytes();
    const k2 = OrderedTerm.encode(["z"]).toBytes();
    const val = EncodedValue.encode({ ok: true }).toBytes();
    await shard.put(k1, val, undefined, table);
    await shard.put(k2, val, undefined, table);

    // Trigger a manual split so a real notifyRouter durable call is registered.
    const notice = await shard.splitNow(undefined, table);
    expect(notice).not.toBeNull();
    if (notice === null) return;

    // Now invoke enqueueRouterNotice again for the SAME rightShardId with a DIFFERENT leftStats
    // timestamp and throwOnError=true (mirroring a durable split retry after getAlarm failure).
    const enqueue = (
      shard as unknown as {
        enqueueRouterNotice(
          splitKey: OrderedTerm,
          rightShardId: string,
          table: string,
          jurisdiction: null,
          leftStats: unknown,
          rightStats?: unknown,
          throwOnError?: boolean,
        ): Promise<void>;
      }
    ).enqueueRouterNotice.bind(shard);

    await enqueue(
      OrderedTerm.parse(notice.splitKey),
      notice.rightShardId,
      table,
      null,
      {
        shardId: state.id.toString(),
        lo: OrderedTerm.EMPTY,
        hi: OrderedTerm.parse(notice.splitKey),
        status: "active",
        rowCount: 99,
        liveBytes: 9999,
        rps: 42,
        epoch: 1,
        seq: 999,
        updatedAtMs: Date.now() + 123_456,
      },
      undefined,
      true,
    );

    await state.storage.deleteAlarm();
  });
});
