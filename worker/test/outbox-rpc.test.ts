import {
  KeystoneIndexedTable,
  type KeystoneIndexableTable,
  type KeystoneIndexDefinition,
} from "@keystonedb/client";
import {
  OrderedTerm,
  ScanCursor,
  ScanCursorToken,
  ShardId,
  type JsonObject,
  type JsonValue,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneOutboxDrainerDO, KeystoneShardDO } from "@keystonedb/server";
import { env, runInDurableObject, SELF } from "cloudflare:test";
import { expect, it } from "vite-plus/test";

type KeystoneRpcTableHandle = ReturnType<NonNullable<typeof env.KEYSTONE>["open"]>;

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function adaptKeystoneTable(table: KeystoneRpcTableHandle): KeystoneIndexableTable {
  return {
    put: (key, value, options) =>
      table.put(key instanceof OrderedTerm ? key.decode() : key, value, options),
    get: (key) => table.get(key instanceof OrderedTerm ? key.decode() : key),
    rm: (key, options) => table.rm(key instanceof OrderedTerm ? key.decode() : key, options),
    scan: async (target, options) => {
      const wireTarget = target instanceof ScanCursor ? target.toBase64() : target;
      const page = await table.scan(wireTarget, options);
      return {
        entries: page.entries.map((entry) => ({
          key: OrderedTerm.encode(entry.key),
          value: entry.value,
        })),
        cursor:
          page.cursor !== null ? ScanCursor.fromBase64(ScanCursorToken.parse(page.cursor)) : null,
      };
    },
  };
}

const byCreatedIndex: KeystoneIndexDefinition = {
  name: "byCreated",
  project: (pk: TupleKey, value: JsonValue) => {
    if (pk[0] !== "repo" || !isJsonObject(value)) {
      return [];
    }
    const createdAt = value["createdAt"];
    const name = value["name"];
    if (typeof createdAt !== "number" || typeof name !== "string") return [];
    return [{ key: [createdAt, name], value }];
  },
};

it("exposes multi-shard outbox RPC and HTTP routes across live shard splits", async () => {
  const tableName = "outbox-rpc-multi-shard";
  using primaryHandle = env.KEYSTONE!.open(tableName);

  // Enable outbox on the root shard via RPC and seed initial rows.
  await primaryHandle.enableOutbox();
  for (let i = 0; i < 6; i++) {
    await primaryHandle.put(["repo", `r-${i}`], { name: `r-${i}`, createdAt: 1_000 + i });
  }

  // Split the primary table into 2 shards via HTTP; child inherits outbox_enabled + partitioned outbox.
  const splitRes = await SELF.fetch(`https://keystone.test/keystone/${tableName}/split`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({}),
  });
  expect(splitRes.status).toBe(200);
  const splitBody = (await splitRes.json()) as { split: boolean; rightShardId: string | null };
  expect(splitBody.split).toBe(true);
  expect(splitBody.rightShardId).not.toBeNull();

  // Write to both left and right shards after split (triggers MOVED -> isolate cache learns rightShardId).
  await primaryHandle.put(["repo", "r-0-updated"], { name: "r-0-updated", createdAt: 999 });
  await primaryHandle.put(["repo", "r-9-right"], { name: "r-9-right", createdAt: 1_099 });

  const shards = await primaryHandle.listShards();
  expect(shards.length).toBeGreaterThanOrEqual(2);

  const httpShardsRes = await SELF.fetch(`https://keystone.test/keystone/${tableName}/shards`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({}),
  });
  expect(httpShardsRes.status).toBe(200);
  const httpShards = (await httpShardsRes.json()) as { shards: string[] };
  expect(httpShards.shards.length).toBeGreaterThanOrEqual(2);

  // Wire KeystoneIndexedTable directly over KeystoneTable RPC (no direct DO bindings needed).
  using indexHandle = env.KEYSTONE!.open(
    KeystoneIndexedTable.indexTableName(tableName, "byCreated"),
  );
  const indexed = new KeystoneIndexedTable({
    name: tableName,
    primary: adaptKeystoneTable(primaryHandle),
    openIndexTable: () => adaptKeystoneTable(indexHandle),
    indexes: { byCreated: byCreatedIndex },
    syncFastPath: false,
    listShards: async () => (await primaryHandle.listShards()).map((id) => ShardId.parse(id)),
    shardOutbox: (shardId) => ({
      readOutbox: (limit) => primaryHandle.readOutbox(shardId, limit),
      ackOutbox: (seqs) => primaryHandle.ackOutbox(shardId, seqs),
    }),
  });

  await indexed.backfillIndex("byCreated");
  const drained = await indexed.drainOutbox();
  expect(drained.shardsVisited).toBeGreaterThanOrEqual(2);
  expect(drained.eventsProcessed).toBe(8);
  expect(drained.eventsAcked).toBe(8);

  const queried = await indexed.queryIndex("byCreated", [], { limit: 20 });
  expect(queried.entries.map((e) => e.indexKey)).toEqual([
    [999, "r-0-updated"],
    [1_000, "r-0"],
    [1_001, "r-1"],
    [1_002, "r-2"],
    [1_003, "r-3"],
    [1_004, "r-4"],
    [1_005, "r-5"],
    [1_099, "r-9-right"],
  ]);

  // Verify HTTP outbox read endpoint cleanly shows 0 remaining entries on both shards.
  for (const shardId of shards) {
    const readRes = await SELF.fetch(`https://keystone.test/keystone/${tableName}/outbox/read`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ shardId, limit: 10 }),
    });
    expect(readRes.status).toBe(200);
    const readBody = (await readRes.json()) as { entries: unknown[] };
    expect(readBody.entries).toHaveLength(0);
  }
});

it("wakes KEYSTONE_OUTBOX_DRAINER using KeystoneOutboxDrainerDO.nameFor(table)", async () => {
  const tableName = "outbox-drainer-name-regression";
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(tableName));

  const notifiedNames: string[] = [];
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    const internal = shard as unknown as {
      env: Record<string, unknown>;
      maybeNotifyOutboxDrainer: (nowMs: number, table: string, urgent: boolean) => void;
    };
    const originalEnv = internal.env;
    internal.env = {
      ...originalEnv,
      KEYSTONE_OUTBOX_DRAINER: {
        getByName(name: string) {
          notifiedNames.push(name);
          return {
            notifyPending: async () => true,
          };
        },
        jurisdiction() {
          return this;
        },
      },
    };
    try {
      internal.maybeNotifyOutboxDrainer(Date.now(), tableName, true);
    } finally {
      internal.env = originalEnv;
    }
  });

  expect(notifiedNames).toEqual([KeystoneOutboxDrainerDO.nameFor(tableName)]);
  expect(notifiedNames[0]).toBe(`keystone:drainer:${tableName}`);
});
