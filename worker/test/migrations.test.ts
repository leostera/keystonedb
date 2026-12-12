import {
  KEYSTONE_ROUTER_MIGRATIONS_TABLE,
  KEYSTONE_SHARD_MIGRATIONS_TABLE,
  KeystoneRouterDO,
  KeystoneShardDO,
  keystoneRouterMigrations,
  keystoneShardMigrations,
  migrateKeystoneSchema,
  type DurableMigrations,
} from "@keystonedb/server";
import { env, runInDurableObject } from "cloudflare:test";
import { expect, it } from "vite-plus/test";

it("KeystoneShardDO and KeystoneRouterDO persist rollback-safe migration histories in workerd", async () => {
  const table = "migrations-workerd";
  using handle = env.KEYSTONE!.open(table);
  await handle.put(["k", 1], { status: "ready" });
  await handle.put(["k", 2], { status: "ready" });

  const shardStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  await runInDurableObject(shardStub, async (_instance, state) => {
    const history = state.storage.sql
      .exec<{ name: string; down: string }>(
        `SELECT name, down FROM ${KEYSTONE_SHARD_MIGRATIONS_TABLE} ORDER BY id ASC`,
      )
      .toArray();
    expect(history.map((row) => row.name)).toEqual(keystoneShardMigrations.map((m) => m.name));
    expect(history.every((row) => row.down.length > 0)).toBe(true);

    // Durability maintains its own separate migration history table.
    const durHistory = state.storage.sql
      .exec<{ name: string }>("SELECT name FROM durability_migrations")
      .toArray();
    expect(durHistory.length).toBeGreaterThan(0);

    // Simulate a future deployment migration, then roll back via KeystoneShardDO.migrate().
    const futureShardMigrations: DurableMigrations = [
      ...keystoneShardMigrations,
      {
        name: "keystone_shard_0099_future_feature",
        up: "CREATE TABLE IF NOT EXISTS keystone_future_tmp (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_future_tmp;",
      },
    ];
    const up = migrateKeystoneSchema(state.storage, futureShardMigrations, {
      table: KEYSTONE_SHARD_MIGRATIONS_TABLE,
    });
    expect(up.applied).toEqual(["keystone_shard_0099_future_feature"]);

    const down = KeystoneShardDO.migrate(state.storage);
    expect(down).toEqual({
      applied: [],
      rolledBack: ["keystone_shard_0099_future_feature"],
    });
  });

  // Live data survived the future migration + rollback untouched.
  expect(await handle.get(["k", 1])).toMatchObject({ found: true, value: { status: "ready" } });

  // Verify KeystoneRouterDO migration history + rollback too.
  await handle.stats();
  const routerStub = env.KEYSTONE_ROUTER.getByName(KeystoneRouterDO.nameFor(table));
  await runInDurableObject(routerStub, async (_instance, state) => {
    const history = state.storage.sql
      .exec<{ name: string; down: string }>(
        `SELECT name, down FROM ${KEYSTONE_ROUTER_MIGRATIONS_TABLE} ORDER BY id ASC`,
      )
      .toArray();
    expect(history.map((row) => row.name)).toEqual(keystoneRouterMigrations.map((m) => m.name));

    const futureRouterMigrations: DurableMigrations = [
      ...keystoneRouterMigrations,
      {
        name: "keystone_router_0099_future_feature",
        up: "CREATE TABLE IF NOT EXISTS keystone_router_tmp (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_router_tmp;",
      },
    ];
    migrateKeystoneSchema(state.storage, futureRouterMigrations, {
      table: KEYSTONE_ROUTER_MIGRATIONS_TABLE,
    });

    const down = KeystoneRouterDO.migrate(state.storage);
    expect(down).toEqual({
      applied: [],
      rolledBack: ["keystone_router_0099_future_feature"],
    });
  });
});
