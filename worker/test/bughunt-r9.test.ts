import { env, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { expect, test } from "vitest";
import { EncodedValue, OrderedTerm, ShardId } from "@keystonedb/shared";
import { KeystoneShardDO } from "@keystonedb/server";

test("workerd R9-1: beginSplit arms durable recoverSplit alarm BEFORE persisting splitting, and alarm recovers wedged shard", async () => {
  const table = "r9-recover-split-alarm";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  // Seed 4 rows directly via core so auto-split does not race with our explicit recoverSplit test.
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    const internal = shard as unknown as {
      core: {
        initRoot: (tableName: string) => void;
        put: (key: OrderedTerm, value: EncodedValue) => { ok: boolean };
      };
    };
    internal.core.initRoot(table);
    for (let i = 0; i < 4; i += 1) {
      const res = internal.core.put(
        OrderedTerm.encode(["k", String(i).padStart(2, "0")]),
        EncodedValue.encode({ i }),
      );
      expect(res.ok).toBe(true);
    }
  });

  // 1. If arming recoverSplit fails, splitNow() MUST NOT leave the shard in status='splitting'.
  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const internal = shard as unknown as {
      alarms: {
        reapTtl: (at: number) => Promise<void>;
        recoverSplit: ((at: number) => Promise<void>) & { cancel: () => Promise<void> };
        wakeDrainer: (at: number) => Promise<void>;
      };
    };
    const origAlarms = internal.alarms;
    const failingRecoverSplit = Object.assign(
      async () => {
        throw new Error("injected recoverSplit setAlarm failure");
      },
      { cancel: async () => undefined },
    );
    internal.alarms = {
      ...origAlarms,
      recoverSplit: failingRecoverSplit,
    };

    let threw = false;
    try {
      await shard.splitNow(undefined, table);
    } catch {
      threw = true;
    } finally {
      internal.alarms = origAlarms;
    }
    expect(threw).toBe(true);
    const meta = state.storage.sql.exec("SELECT status FROM keystone_meta WHERE id = 1").one();
    expect(meta["status"]).toBe("active");
  });

  // 2. Simulate a shard that crashed mid-split (status='splitting' with recoverSplit alarm armed).
  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const internal = shard as unknown as {
      core: {
        beginSplit: (rightId: ShardId) => unknown;
      };
      alarms: {
        recoverSplit: (at: number) => Promise<void>;
      };
    };
    const rightId = ShardId.fromDoId(env.KEYSTONE_SHARD.newUniqueId());
    await internal.alarms.recoverSplit(Date.now() - 1);
    const payload = internal.core.beginSplit(rightId);
    expect(payload).not.toBeNull();
    const meta = state.storage.sql.exec("SELECT status FROM keystone_meta WHERE id = 1").one();
    expect(meta["status"]).toBe("splitting");
  });

  // 3. Running the durable alarm MUST execute recoverSplit, finish the split, and return to 'active'!
  await runDurableObjectAlarm(rootStub);

  const postMeta = await runInDurableObject(rootStub, async (_instance, state) => {
    const meta = state.storage.sql
      .exec("SELECT status, hi, right_shard_id FROM keystone_meta WHERE id = 1")
      .one();
    const pendingRecover = state.storage.sql
      .exec("SELECT COUNT(*) AS cnt FROM durability_alarms WHERE name = 'recoverSplit'")
      .one();
    return {
      status: meta["status"],
      hasHi: meta["hi"] !== null,
      hasRight: meta["right_shard_id"] !== null,
      pendingRecover: pendingRecover["cnt"],
    };
  });
  expect(postMeta.status).toBe("active");
  expect(postMeta.hasHi).toBe(true);
  expect(postMeta.hasRight).toBe(true);
  expect(postMeta.pendingRecover).toBe(0);
});

test("workerd R9-4: writes inside the 1s drainer throttle window arm trailing-edge wakeDrainer alarm", async () => {
  const table = "r9-trailing-drainer-wake";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  // Write #1 triggers immediate notifyPending (sets lastDrainerNotifyAt = now).
  const k1 = OrderedTerm.encode(["doc", "1"]).toBytes();
  const k2 = OrderedTerm.encode(["doc", "2"]).toBytes();
  const val = EncodedValue.encode({ tag: "a", score: 1 }).toBytes();

  // Inject a mock KEYSTONE_OUTBOX_DRAINER namespace on the DO instance to observe wakes!
  let notifyCount = 0;
  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    shard.enableOutbox(table);
    const internal = shard as unknown as {
      env: Record<string, unknown>;
    };
    const origDrainer = internal.env["KEYSTONE_OUTBOX_DRAINER"];
    internal.env = {
      ...internal.env,
      KEYSTONE_OUTBOX_DRAINER: {
        jurisdiction: () => internal.env["KEYSTONE_OUTBOX_DRAINER"],
        getByName: () => ({
          notifyPending: async () => {
            notifyCount += 1;
            return { scheduled: true };
          },
        }),
      },
    };

    try {
      // Write #1: immediate notifyPending (0 wakeDrainer alarms needed on happy path!).
      const r1 = await shard.put(k1, val, undefined, table, undefined, true);
      expect(r1.ok).toBe(true);
      expect(notifyCount).toBe(1);

      // Write #2 right away (within 1_000ms throttle window): MUST arm trailing-edge wakeDrainer alarm!
      const r2 = await shard.put(k2, val, undefined, table, undefined, true);
      expect(r2.ok).toBe(true);
      expect(notifyCount).toBe(1);

      const wakeRows = state.storage.sql
        .exec("SELECT COUNT(*) AS cnt FROM durability_alarms WHERE name = 'wakeDrainer'")
        .one();
      expect(wakeRows["cnt"]).toBe(1);

      // Write #3 still inside throttle window: hits RAM cache (still 1 wakeDrainer alarm, no spam!).
      const k3 = OrderedTerm.encode(["doc", "3"]).toBytes();
      const r3 = await shard.put(k3, val, undefined, table, undefined, true);
      expect(r3.ok).toBe(true);
      expect(notifyCount).toBe(1);
    } finally {
      internal.env = { ...internal.env, KEYSTONE_OUTBOX_DRAINER: origDrainer };
    }
  });
});
