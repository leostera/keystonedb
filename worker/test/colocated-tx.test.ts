import { env, runInDurableObject } from "cloudflare:test";
import { expect, it } from "vitest";
import { KeystoneShardDO } from "@keystonedb/server";
import { iterateWatch } from "@keystonedb/client";
import type { TupleKey } from "@keystonedb/shared";

it("colocated tx(), expectedVersion CAS, group-aligned splits, and live watch over Workers RPC", async () => {
  const keystone = env.KEYSTONE;
  expect(keystone).toBeDefined();
  if (keystone === undefined) return;

  const table = "colocated-tx-rpc";
  using db = keystone.open(table, { colocationDepth: 2 });

  // Seed owner + watch inbox on host mac-1
  const ownerPut = await db.put(["h", "mac-1", "owner", "cli-1", "ag-1"], "active");
  expect(ownerPut.swapped).toBe(true);
  expect(ownerPut.version).toBeGreaterThan(0);

  // Also seed host mac-2 so we can force a group-aligned split between mac-1 and mac-2
  await db.put(["h", "mac-2", "owner", "cli-1", "ag-2"], "active");

  using sub = await db.subscribe(["h", "mac-2", "inbox"]);

  // Split root shard explicitly -> must align strictly on ["h", "mac-2"]
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  const splitNotice = await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    return shard.splitNow(undefined, table);
  });
  expect(splitNotice).not.toBeNull();

  // Atomic multi-key enqueue on mac-2 (chases MOVED cleanly!)
  const idempKey: TupleKey = ["h", "mac-2", "idemp", "cli-1", "ag-2", "req-42"];
  const subKey: TupleKey = ["h", "mac-2", "sub", "sub-42"];
  const inboxKey: TupleKey = ["h", "mac-2", "inbox", 1000, "sub-42"];
  const qlenKey: TupleKey = ["h", "mac-2", "qlen", "ag-2"];

  const enq = await db.tx({
    checks: [
      { key: ["h", "mac-2", "owner", "cli-1", "ag-2"], expected: "active" },
      { key: idempKey, ifAbsent: true },
      { key: qlenKey, ifAbsent: true },
    ],
    ops: [
      { op: "put", key: idempKey, value: { submissionId: "sub-42", fp: "hash1" }, ttlMs: 60_000 },
      { op: "put", key: subKey, value: { state: "queued", text: "ping" } },
      { op: "put", key: inboxKey, value: { subId: "sub-42" } },
      { op: "put", key: qlenKey, value: 1 },
    ],
  });
  expect(enq.committed).toBe(true);
  if (!enq.committed) return;
  expect(enq.versions).toHaveLength(4);

  // Watch subscription wakes immediately on tx() inbox put!
  const iter = iterateWatch(sub)[Symbol.asyncIterator]();
  const ev1 = await iter.next();
  expect(ev1.done).toBe(false);
  if (!ev1.done && ev1.value.type === "put") {
    expect(ev1.value.key).toEqual(inboxKey);
    expect(ev1.value.value).toEqual({ subId: "sub-42" });
  }

  // Duplicate idemp returns conflicting value + version + expiresAtMs in 1 RTT
  const dup = await db.tx({
    checks: [{ key: idempKey, ifAbsent: true }],
    ops: [{ op: "put", key: ["h", "mac-2", "sub", "sub-99"], value: { state: "queued" } }],
  });
  expect(dup.committed).toBe(false);
  if (!dup.committed) {
    expect(dup.conflict.found).toBe(true);
    expect(dup.conflict.value).toEqual({ submissionId: "sub-42", fp: "hash1" });
    expect(dup.conflict.version).toBe(enq.versions[0]);
    expect(dup.conflict.expiresAtMs).toBeGreaterThan(Date.now());
  }

  // Drain ack via expectedVersion CAS + atomic rm(inbox) + rm(qlen)
  const subRow = await db.get(subKey);
  expect(subRow.found).toBe(true);
  if (!subRow.found) return;
  expect(subRow.version).toBe(enq.versions[1]);

  const ack = await db.tx({
    checks: [
      { key: subKey, expectedVersion: subRow.version },
      { key: qlenKey, expected: 1 },
    ],
    ops: [
      { op: "put", key: subKey, value: { state: "delivered" } },
      { op: "rm", key: inboxKey },
      { op: "rm", key: qlenKey },
    ],
  });
  expect(ack.committed).toBe(true);

  const ev2 = await iter.next();
  expect(ev2.done).toBe(false);
  if (!ev2.done) {
    expect(ev2.value.type).toBe("rm");
    if (ev2.value.type === "rm") {
      expect(ev2.value.key).toEqual(inboxKey);
    }
  }

  // Reopening the same table with mismatched colocationDepth fails fast
  using wrongDepth = keystone.open(table, { colocationDepth: 3 });
  let mismatchErr: unknown;
  try {
    await wrongDepth.get(["h", "mac-1", "owner", "cli-1", "ag-1"]);
  } catch (err) {
    mismatchErr = err;
  }
  expect(mismatchErr).toBeDefined();
});

it("R7-BUG 1 & R7-BUG 3: single-group colocated shard does not burn split_epoch / lock out future splits, and unused child shards stay unused", async () => {
  const keystone = env.KEYSTONE;
  expect(keystone).toBeDefined();
  if (keystone === undefined) return;

  const table = "colocated-r7-single-group-lockout";
  using db = keystone.open(table, { colocationDepth: 2 });

  // Exceed KEYSTONE_SPLIT_THRESHOLD (4) with rows belonging to ONLY ONE colocation group ["h", "g1"].
  for (let i = 0; i < 6; i += 1) {
    const res = await db.put(["h", "g1", `k-${i}`], { i });
    expect(res.swapped).toBe(true);
  }

  // Run any scheduled DO alarms on the root shard (previously this burned split:table:0 permanently!).
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  await runInDurableObject(rootStub, async (_instance, state) => {
    await state.storage.setAlarm(Date.now());
  });
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    await shard.alarm();
  });

  // Still 1 shard (cannot split single group ["h", "g1"]).
  const metaBefore = await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    return shard.meta();
  });
  expect(metaBefore.rightShardId).toBeNull();

  // Now add a SECOND colocation group ["h", "g2"] -> shard is now splittable AND over split threshold!
  await db.put(["h", "g2", "k-0"], { g: 2 });

  // Run the scheduled split alarm — MUST actually split instead of hitting DuplicateDurableCallError lockout!
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    await shard.alarm();
  });

  const metaAfter = await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    return shard.meta();
  });
  expect(metaAfter.rightShardId).not.toBeNull();

  // R7-BUG 3: Hitting a brand-new unused non-root shard DO with colocationDepth MUST NOT
  // mutate its colocation_depth or throw KeystoneColocationError — tx() returns RETRY.
  const unusedStub = env.KEYSTONE_SHARD.get(env.KEYSTONE_SHARD.newUniqueId());
  const unusedTx = await runInDurableObject(unusedStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    return shard.tx(
      new Uint8Array([0x50, 0x68, 0x00, 0x50, 0x67, 0x31, 0x00]),
      [],
      [],
      table,
      Date.now(),
      null,
      2,
    );
  });
  expect(unusedTx).toEqual({ ok: false, code: "RETRY" });
  const unusedDepth = await runInDurableObject(unusedStub, async (_instance, state) => {
    const row = state.storage.sql
      .exec("SELECT status, colocation_depth FROM keystone_meta WHERE id = 1")
      .one();
    return { status: row["status"], colocationDepth: row["colocation_depth"] };
  });
  expect(unusedDepth).toEqual({ status: "unused", colocationDepth: null });
});
