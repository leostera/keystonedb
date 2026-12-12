import { env, runInDurableObject, SELF } from "cloudflare:test";
import { expect, test } from "vitest";
import { iterateWatch } from "@keystonedb/client";
import { KeystoneShardDO, KeystoneTable, type KeystoneServiceEnv } from "@keystonedb/server";

async function postJson<T>(path: string, body?: unknown): Promise<T> {
  const response = await SELF.fetch(`https://keystone.test${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
  });
  expect(response.status).toBe(200);
  return (await response.json()) as T;
}

test("workerd: Per-Key TTL expires lazily, supports lease CAS re-acquire, and reaps via shard DO", async () => {
  const table = "ttl-workerd-e2e";
  const futureExpiry = Date.now() + 60_000;

  const created = await postJson<{ swapped: boolean; expiresAtMs?: number }>(
    `/keystone/${table}/put`,
    {
      key: ["lease", "worker-1"],
      value: { holder: "a" },
      options: { ifAbsent: true, expiresAtMs: futureExpiry },
    },
  );
  expect(created.swapped).toBe(true);
  expect(created.expiresAtMs).toBe(futureExpiry);

  const got = await postJson<{ found: boolean; value?: unknown; expiresAtMs?: number }>(
    `/keystone/${table}/get`,
    { key: ["lease", "worker-1"] },
  );
  expect(got).toMatchObject({ found: true, value: { holder: "a" }, expiresAtMs: futureExpiry });

  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  await runInDurableObject(rootStub, async (instance, state) => {
    const shard = instance as KeystoneShardDO;
    const reaped = await shard.reapExpired(futureExpiry + 10);
    expect(reaped.reapedCount).toBe(1);
    expect(reaped.nextDeadlineMs).toBeNull();
    await state.storage.deleteAlarm();
  });

  const missing = await postJson<{ found: boolean }>(`/keystone/${table}/get`, {
    key: ["lease", "worker-1"],
  });
  expect(missing).toEqual({ found: false });

  const reacquired = await postJson<{ swapped: boolean }>(`/keystone/${table}/put`, {
    key: ["lease", "worker-1"],
    value: { holder: "b" },
    options: { ifAbsent: true, ttlMs: 30_000 },
  });
  expect(reacquired.swapped).toBe(true);

  await runInDurableObject(rootStub, async (_instance, state) => {
    await state.storage.deleteAlarm();
  });
});

test("workerd: Hibernatable WebSocket subscribe() streams put/rm and hands off cleanly across live split", async () => {
  const table = "watch-workerd-split";
  const db = new KeystoneTable(env as unknown as KeystoneServiceEnv, table);

  await db.put(["jobs", "a"], { step: 0 });
  await db.put(["jobs", "b"], { step: 0 });
  await db.put(["jobs", "m"], { step: 0 });
  await db.put(["jobs", "y"], { step: 0 });
  await db.put(["jobs", "z"], { step: 0 });

  using sub = await db.subscribe(["jobs"]);
  const iter = sub[Symbol.asyncIterator]();

  // 1. Live put on root shard before split
  await db.put(["jobs", "a"], { step: 1 });
  const ev1 = await iter.next();
  expect(ev1.done).toBe(false);
  expect(ev1.value).toMatchObject({
    type: "put",
    key: ["jobs", "a"],
    value: { step: 1 },
  });

  // 2. Trigger a real live split on root shard while subscribed
  const splitRes = await postJson<{ split: boolean; rightShardId: string | null }>(
    `/keystone/${table}/split`,
  );
  expect(splitRes.split).toBe(true);
  expect(splitRes.rightShardId).not.toBeNull();

  // 3. Write to a key on the NEW right shard AND delete a key on the left shard
  await db.put(["jobs", "z"], { step: 2, onRight: true });
  await db.rm(["jobs", "a"]);

  const seen: Array<{ type: string; key: unknown; value: unknown }> = [];
  for (let i = 0; i < 2; i += 1) {
    const next = await iter.next();
    expect(next.done).toBe(false);
    if (next.value.type !== "resync_required") {
      seen.push({ type: next.value.type, key: next.value.key, value: next.value.value });
    }
  }
  expect(seen).toContainEqual({
    type: "put",
    key: ["jobs", "z"],
    value: { step: 2, onRight: true },
  });
  expect(seen).toContainEqual({
    type: "rm",
    key: ["jobs", "a"],
    value: undefined,
  });

  // 4. Verify real workerd HTTP WebSocket upgrade route `/keystone/:table/watch` works
  const wsRes = await SELF.fetch(
    `https://keystone.test/keystone/${table}/watch?prefix=${encodeURIComponent(JSON.stringify(["jobs"]))}`,
    { headers: { Upgrade: "websocket" } },
  );
  expect(wsRes.status).toBe(101);
  expect(wsRes.webSocket).not.toBeNull();
  wsRes.webSocket?.accept();
  const readyPromise = new Promise<string>((resolve) => {
    wsRes.webSocket?.addEventListener("message", (ev) => {
      if (typeof ev.data === "string") resolve(ev.data);
    });
  });
  const readyMsg = JSON.parse(await readyPromise) as { type: string };
  expect(readyMsg.type).toBe("ready");
  wsRes.webSocket?.close(1000, "done");

  const shards = await db.listShards();
  for (const shardId of shards) {
    const stub = env.KEYSTONE_SHARD.get(env.KEYSTONE_SHARD.idFromString(shardId));
    await runInDurableObject(stub, async (_inst, state) => {
      await state.storage.deleteAlarm();
    });
  }
});

test("redteam: Workers RPC Service Binding env.KEYSTONE.open().subscribe() streams across live splits & auto-disposes", async () => {
  const table = "watch-rpc-service-binding";
  using db = env.KEYSTONE!.open(table);

  await db.put(["cfg", "a"], { v: 1 });
  await db.put(["cfg", "m"], { v: 1 });
  await db.put(["cfg", "z"], { v: 1 });

  using rpcSub = await db.subscribe(["cfg"]);
  await using events = iterateWatch(rpcSub);

  // Live put over Service Binding RPC before split
  await db.put(["cfg", "a"], { v: 2 }, { ttlMs: 60_000 });
  const first = await events.next();
  expect(first.done).toBe(false);
  expect(first.value).toMatchObject({
    type: "put",
    key: ["cfg", "a"],
    value: { v: 2 },
  });
  if (!first.done && first.value.type === "put") {
    expect(typeof first.value.expiresAtMs).toBe("number");
  }

  // Trigger live split while subscribed over Workers RPC
  const splitRes = await postJson<{ split: boolean; rightShardId: string | null }>(
    `/keystone/${table}/split`,
  );
  expect(splitRes.split).toBe(true);

  await db.put(["cfg", "z"], { v: 99 });
  const second = await events.next();
  expect(second.done).toBe(false);
  expect(second.value).toMatchObject({
    type: "put",
    key: ["cfg", "z"],
    value: { v: 99 },
  });

  // Malformed /watch query parameters must return 400 (never 500)
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  const badHex = await rootStub.fetch("https://keystone-shard.internal/watch?prefixHex=zzzz", {
    headers: { Upgrade: "websocket" },
  });
  expect(badHex.status).toBe(400);

  const badAfter = await rootStub.fetch("https://keystone-shard.internal/watch?afterVersion=-5", {
    headers: { Upgrade: "websocket" },
  });
  expect(badAfter.status).toBe(400);

  const shards = await db.listShards();
  for (const shardId of shards) {
    const stub = env.KEYSTONE_SHARD.get(env.KEYSTONE_SHARD.idFromString(shardId));
    await runInDurableObject(stub, async (_inst, state) => {
      await state.storage.deleteAlarm();
    });
  }
});

test("redteam: post-hibernation longer-TTL put does not push back an earlier armed reapTtl alarm", async () => {
  const table = "ttl-hibernation-alarm-order";
  using db = env.KEYSTONE!.open(table);
  const now = Date.now();
  const shortDeadline = now + 30_000;
  const longDeadline = now + 300_000;

  await db.put(["k", "short"], { v: 1 }, { expiresAtMs: shortDeadline });
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));

  // Simulate hibernation reset of in-memory scheduledTtlDeadlineMs, then write a much longer TTL.
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as unknown as { scheduledTtlDeadlineMs: number | null };
    shard.scheduledTtlDeadlineMs = null;
  });

  await db.put(["k", "long"], { v: 2 }, { expiresAtMs: longDeadline });

  await runInDurableObject(rootStub, async (_instance, state) => {
    const alarmAt = await state.storage.getAlarm();
    expect(alarmAt).not.toBeNull();
    // Alarm must remain at or before shortDeadline (+ small clock jitter), NOT pushed out to longDeadline!
    expect(alarmAt!).toBeLessThanOrEqual(shortDeadline + 500);
    await state.storage.deleteAlarm();
  });
});

test("DurabilityShard: splitting all TTL keys onto right sibling arms R and cancels stale reapTtl alarm on L", async () => {
  const table = "durability-shard-ttl-reconcile";
  using db = env.KEYSTONE!.open(table);
  const now = Date.now();
  const ttlDeadline = now + 45_000;

  // Stay below test KEYSTONE_SPLIT_THRESHOLD (4) so root does not auto-split before
  // our explicit split: permanent keys on the left half, single TTL key on the right half.
  await db.put(["k", 0], { side: "left" });
  await db.put(["k", 1], { side: "left" });
  await db.put(["k", 9], { side: "right" }, { expiresAtMs: ttlDeadline });

  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  await runInDurableObject(rootStub, async (_instance, state) => {
    const preSplitAlarms = state.storage.sql
      .exec("SELECT name, scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
      .toArray();
    expect(preSplitAlarms.length).toBe(1);
    expect(preSplitAlarms[0]?.["scheduled_at"]).toBe(ttlDeadline);
  });

  const splitBody = await postJson<{ split: boolean; rightShardId: string | null }>(
    `/keystone/${table}/split`,
  );
  expect(splitBody.split).toBe(true);
  expect(splitBody.rightShardId).not.toBeNull();

  // Left shard has NO remaining TTL keys -> reapTtl row in durability_alarms is dropped!
  await runInDurableObject(rootStub, async (_instance, state) => {
    const leftAlarms = state.storage.sql
      .exec("SELECT name FROM durability_alarms WHERE name = 'reapTtl'")
      .toArray();
    expect(leftAlarms.length).toBe(0);
    await state.storage.deleteAlarm();
  });

  // Right shard has the TTL key -> reapTtl is armed at ttlDeadline!
  const rightStub = env.KEYSTONE_SHARD.get(
    env.KEYSTONE_SHARD.idFromString(splitBody.rightShardId!),
  );
  await runInDurableObject(rightStub, async (_instance, state) => {
    const rightAlarms = state.storage.sql
      .exec("SELECT name, scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
      .toArray();
    expect(rightAlarms.length).toBe(1);
    expect(rightAlarms[0]?.["scheduled_at"]).toBe(ttlDeadline);
    const alarmAt = await state.storage.getAlarm();
    expect(alarmAt).toBe(ttlDeadline);
    await state.storage.deleteAlarm();
  });
});
