import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  ShardId,
  TableName,
  EncodedValue,
  OrderedTerm,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
} from "@keystonedb/shared";
import {
  createKeystoneMigrationStorage,
  KEYSTONE_ROUTER_MIGRATIONS_TABLE,
  KEYSTONE_SHARD_MIGRATIONS_TABLE,
  KeystoneRouterCore,
  KeystoneShardCore,
  keystoneRouterMigrations,
  keystoneShardMigrations,
  isKeystoneSchemaCurrent,
  migrateKeystoneSchema,
  type DurableMigrations,
} from "../src/core.ts";

function createSqliteHost(): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((v) => (v instanceof ArrayBuffer ? new Uint8Array(v) : v));
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) {
            throw new Error(`Expected 1 row from SQLite query: ${query}`);
          }
          return first;
        },
      };
    },
  };
  let txDepth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      if (txDepth > 0) {
        return fn();
      }
      txDepth += 1;
      try {
        return db.transaction(fn)();
      } finally {
        txDepth -= 1;
      }
    },
  };
  return { db, sql, tx };
}

function listTables(db: Database): string[] {
  const rows = db
    .query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name ASC")
    .all() as Array<{ name: string }>;
  return rows.map((row) => row.name);
}

describe("DurabilityMigrations for KeystoneShardCore and KeystoneRouterCore", () => {
  test("fresh shard and router record full migration history with down scripts and hit warm fast-path", () => {
    const shardHost = createSqliteHost();
    const shardStorage = createKeystoneMigrationStorage(shardHost.sql, shardHost.tx);

    expect(
      isKeystoneSchemaCurrent(
        shardHost.sql,
        KEYSTONE_SHARD_MIGRATIONS_TABLE,
        keystoneShardMigrations,
      ),
    ).toBe(false);

    const firstShard = KeystoneShardCore.migrate(shardStorage);
    expect(firstShard).toEqual({
      applied: [
        "keystone_shard_0001_meta",
        "keystone_shard_0002_kv",
        "keystone_shard_0003_outbox",
        "keystone_shard_0004_outbox_key_idx",
        "keystone_shard_0005_jurisdiction",
        "keystone_shard_0006_kv_expires_at",
        "keystone_shard_0007_kv_expires_idx",
        "keystone_shard_0008_watch_log",
        "keystone_shard_0009_watch_compacted",
        "keystone_shard_0010_kv_bytes_dirty",
        "keystone_shard_0011_kv_version",
        "keystone_shard_0012_colocation_depth",
        "keystone_shard_0013_blob_gc",
      ],
      rolledBack: [],
    });
    expect(
      isKeystoneSchemaCurrent(
        shardHost.sql,
        KEYSTONE_SHARD_MIGRATIONS_TABLE,
        keystoneShardMigrations,
      ),
    ).toBe(true);
    expect(KeystoneShardCore.migrate(shardStorage)).toEqual({ applied: [], rolledBack: [] });

    // Constructing KeystoneShardCore on an already-migrated DB works cleanly and preserves history.
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), shardHost.sql, shardHost.tx);
    shard.initRoot(TableName.parse("users"));
    const putRes = shard.put(OrderedTerm.encode(["u", 1]), EncodedValue.encode({ ok: true }));
    expect(putRes).toMatchObject({ ok: true, swapped: true });

    const shardTables = listTables(shardHost.db);
    expect(shardTables).toContain(KEYSTONE_SHARD_MIGRATIONS_TABLE);
    expect(shardTables).not.toContain("durability_migrations");

    const routerHost = createSqliteHost();
    const routerStorage = createKeystoneMigrationStorage(routerHost.sql, routerHost.tx);
    const firstRouter = KeystoneRouterCore.migrate(routerStorage);
    expect(firstRouter).toEqual({
      applied: [
        "keystone_router_0001_meta",
        "keystone_router_0002_routes",
        "keystone_router_0003_shard_stats",
        "keystone_router_0004_jurisdiction",
        "keystone_router_0005_colocation_depth",
      ],
      rolledBack: [],
    });
    expect(
      isKeystoneSchemaCurrent(
        routerHost.sql,
        KEYSTONE_ROUTER_MIGRATIONS_TABLE,
        keystoneRouterMigrations,
      ),
    ).toBe(true);
    expect(KeystoneRouterCore.migrate(routerStorage)).toEqual({ applied: [], rolledBack: [] });

    const router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);
    expect(router.snapshot()).toHaveLength(1);
    expect(listTables(routerHost.db)).toContain(KEYSTONE_ROUTER_MIGRATIONS_TABLE);
  });

  test("automatic rollback on code downgrade reverts 1 or 2 future migrations via stored down scripts without data loss", () => {
    const host = createSqliteHost();
    const storage = createKeystoneMigrationStorage(host.sql, host.tx);

    // Start on current schema and write live KV data.
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("acct:1"));
    const key = OrderedTerm.encode(["repo", "alpha"]);
    const val = EncodedValue.encode({ status: "ready", size: 42 });
    expect(shard.put(key, val)).toMatchObject({ ok: true, swapped: true });

    // Simulate deploying a newer Worker version with 2 additional migrations.
    const futureMigrations: DurableMigrations = [
      ...keystoneShardMigrations,
      {
        name: "keystone_shard_0091_audit_log",
        up: "CREATE TABLE IF NOT EXISTS keystone_audit (id INTEGER PRIMARY KEY, note TEXT NOT NULL);",
        down: "DROP TABLE IF EXISTS keystone_audit;",
      },
      {
        name: "keystone_shard_0092_audit_idx",
        up: "CREATE INDEX IF NOT EXISTS idx_keystone_audit_note ON keystone_audit (note);",
        down: "DROP INDEX IF EXISTS idx_keystone_audit_note;",
      },
    ];
    const upgraded = migrateKeystoneSchema(storage, futureMigrations, {
      table: KEYSTONE_SHARD_MIGRATIONS_TABLE,
    });
    expect(upgraded).toEqual({
      applied: ["keystone_shard_0091_audit_log", "keystone_shard_0092_audit_idx"],
      rolledBack: [],
    });
    expect(listTables(host.db)).toContain("keystone_audit");

    // Simulate rolling back to the previous Worker version (only knows keystoneShardMigrations).
    expect(
      isKeystoneSchemaCurrent(host.sql, KEYSTONE_SHARD_MIGRATIONS_TABLE, keystoneShardMigrations),
    ).toBe(false);
    const downgraded = KeystoneShardCore.migrate(storage);
    expect(downgraded).toEqual({
      applied: [],
      rolledBack: ["keystone_shard_0092_audit_idx", "keystone_shard_0091_audit_log"],
    });
    expect(listTables(host.db)).not.toContain("keystone_audit");
    expect(
      isKeystoneSchemaCurrent(host.sql, KEYSTONE_SHARD_MIGRATIONS_TABLE, keystoneShardMigrations),
    ).toBe(true);

    // Existing KV data and shard metadata remain completely intact after rollback.
    const reopened = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    const fetched = reopened.get(key);
    expect(fetched).toMatchObject({ ok: true, found: true });
    if (fetched.ok && fetched.found) {
      expect(fetched.value.decode()).toEqual({ status: "ready", size: 42 });
    }
  });

  test("refuses automatic rollback when schema is more than 2 migrations ahead", () => {
    const host = createSqliteHost();
    const storage = createKeystoneMigrationStorage(host.sql, host.tx);
    KeystoneRouterCore.migrate(storage);

    const tooFarAhead: DurableMigrations = [
      ...keystoneRouterMigrations,
      {
        name: "keystone_router_0091_a",
        up: "CREATE TABLE keystone_r_a (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_r_a;",
      },
      {
        name: "keystone_router_0092_b",
        up: "CREATE TABLE keystone_r_b (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_r_b;",
      },
      {
        name: "keystone_router_0093_c",
        up: "CREATE TABLE keystone_r_c (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_r_c;",
      },
    ];
    migrateKeystoneSchema(storage, tooFarAhead, { table: KEYSTONE_ROUTER_MIGRATIONS_TABLE });

    expect(() => KeystoneRouterCore.migrate(storage)).toThrow(/refusing to revert more than 2/i);
    // All 3 tables remain untouched because the check aborts before reverting.
    const tables = listTables(host.db);
    expect(tables).toContain("keystone_r_a");
    expect(tables).toContain("keystone_r_b");
    expect(tables).toContain("keystone_r_c");
  });

  test("supports explicit target rollback and full teardown (target: null)", () => {
    const host = createSqliteHost();
    const storage = createKeystoneMigrationStorage(host.sql, host.tx);
    KeystoneShardCore.migrate(storage);

    const partial = KeystoneShardCore.migrate(storage, "keystone_shard_0002_kv");
    expect(partial).toEqual({
      applied: [],
      rolledBack: [
        "keystone_shard_0013_blob_gc",
        "keystone_shard_0012_colocation_depth",
        "keystone_shard_0011_kv_version",
        "keystone_shard_0010_kv_bytes_dirty",
        "keystone_shard_0009_watch_compacted",
        "keystone_shard_0008_watch_log",
        "keystone_shard_0007_kv_expires_idx",
        "keystone_shard_0006_kv_expires_at",
        "keystone_shard_0005_jurisdiction",
        "keystone_shard_0004_outbox_key_idx",
        "keystone_shard_0003_outbox",
      ],
    });
    expect(listTables(host.db)).toContain("keystone_meta");
    expect(listTables(host.db)).toContain("keystone_kv");
    expect(listTables(host.db)).not.toContain("keystone_outbox");

    const fullDown = KeystoneShardCore.migrate(storage, null);
    expect(fullDown).toEqual({
      applied: [],
      rolledBack: ["keystone_shard_0002_kv", "keystone_shard_0001_meta"],
    });
    expect(listTables(host.db)).not.toContain("keystone_meta");
    expect(listTables(host.db)).not.toContain("keystone_kv");
    expect(listTables(host.db)).not.toContain(KEYSTONE_SHARD_MIGRATIONS_TABLE);
  });

  test("failed migration rolls back atomically leaving prior schema and history untouched", () => {
    const host = createSqliteHost();
    const storage = createKeystoneMigrationStorage(host.sql, host.tx);
    KeystoneShardCore.migrate(storage);

    const broken: DurableMigrations = [
      ...keystoneShardMigrations,
      {
        name: "keystone_shard_0091_valid_step",
        up: "CREATE TABLE keystone_temp_ok (id INTEGER PRIMARY KEY);",
        down: "DROP TABLE IF EXISTS keystone_temp_ok;",
      },
      {
        name: "keystone_shard_0092_broken_step",
        up: "THIS IS NOT VALID SQL;",
        down: "SELECT 1;",
      },
    ];

    expect(() =>
      migrateKeystoneSchema(storage, broken, { table: KEYSTONE_SHARD_MIGRATIONS_TABLE }),
    ).toThrow();

    // Even step 0005 was rolled back by the outer transactionSync.
    expect(listTables(host.db)).not.toContain("keystone_temp_ok");
    expect(
      isKeystoneSchemaCurrent(host.sql, KEYSTONE_SHARD_MIGRATIONS_TABLE, keystoneShardMigrations),
    ).toBe(true);
  });

  test("pre-migration legacy shard DB upgrades smoothly into tracked migrations without losing data", () => {
    const host = createSqliteHost();
    // Create an ancient pre-migration keystone_meta (missing kv_bytes, table_name, stats_seq, version_clock, outbox_enabled)
    host.db.exec(`
      CREATE TABLE keystone_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        status TEXT NOT NULL,
        lo BLOB NOT NULL,
        hi BLOB,
        right_shard_id TEXT,
        split_mid BLOB,
        split_right_id TEXT,
        split_from_id TEXT,
        split_epoch INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE keystone_kv (
        key BLOB PRIMARY KEY,
        value BLOB NOT NULL
      ) WITHOUT ROWID;
    `);
    const k = OrderedTerm.encode(["legacy", 1]);
    const v = EncodedValue.encode({ hello: "world" });
    host.db
      .query(
        "INSERT INTO keystone_meta (id, status, lo, hi, right_shard_id, split_mid, split_right_id, split_from_id, split_epoch) VALUES (1, 'active', ?, NULL, NULL, NULL, NULL, NULL, 0)",
      )
      .run(OrderedTerm.EMPTY.toBytes());
    host.db
      .query("INSERT INTO keystone_kv (key, value) VALUES (?, ?)")
      .run(k.toBytes(), v.toBytes());

    // Constructing KeystoneShardCore runs KeystoneShardCore.migrate + ensureMetaColumns losslessly.
    const shard = new KeystoneShardCore(ShardId.parse("shard-legacy"), host.sql, host.tx);
    expect(
      isKeystoneSchemaCurrent(host.sql, KEYSTONE_SHARD_MIGRATIONS_TABLE, keystoneShardMigrations),
    ).toBe(true);
    const got = shard.get(k);
    expect(got).toMatchObject({ ok: true, found: true });
    if (got.ok && got.found) {
      expect(got.value.decode()).toEqual({ hello: "world" });
    }
    expect(shard.kvBytes()).toBe(k.byteLength + v.byteLength);
  });
});
