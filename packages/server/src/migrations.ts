// Rollback-safe SQLite schema migrations for KeystoneShardDO and KeystoneRouterDO,
// backed by `durability`'s atomic `migrate()` engine.
//
// Each migration stores its `down` script in an application-owned history table
// (`keystone_shard_migrations` / `keystone_router_migrations`), kept separate from
// `durability_migrations`:
//   - All upgrades and rollbacks run inside a single `storage.transactionSync`.
//   - If a newer deployment applies up to 2 additional migrations and we later
//     roll back to an older Worker version, construction automatically executes
//     the stored `down` scripts in reverse order to restore the older schema.
//   - Refuses to revert more than 2 unknown future migrations so an accidental
//     ancient deploy cannot silently unwind a schema.
//   - Warm wakes check `isKeystoneSchemaCurrent()` in a single SQLite read and skip
//     `migrate()` completely when the history matches.

import type { KeystoneSqlStorage, KeystoneTransactionHost, SqlValue } from "@keystonedb/shared";
import {
  migrate,
  type DurabilityMigrationResult,
  type DurableMigrations,
  type MigrateOptions,
} from "durability";

export type { DurabilityMigrationResult, DurableMigrations, MigrateOptions };

export const KEYSTONE_SHARD_MIGRATIONS_TABLE = "keystone_shard_migrations";
export const KEYSTONE_ROUTER_MIGRATIONS_TABLE = "keystone_router_migrations";

export interface KeystoneMigrationStorage {
  readonly sql: KeystoneSqlStorage;
  transactionSync<T>(fn: () => T): T;
}

// Ordered SQLite migrations for KeystoneShardDO.
// Every migration uses a single DDL statement so both Cloudflare workerd
// SqlStorage and local Bun/Node SQLite hosts execute identically, and
// `IF NOT EXISTS` / `IF EXISTS` lets pre-migration live shards adopt tracked
// history losslessly without dropping existing rows.
export const keystoneShardMigrations: DurableMigrations = [
  {
    name: "keystone_shard_0001_meta",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        status TEXT NOT NULL,
        lo BLOB NOT NULL,
        hi BLOB,
        right_shard_id TEXT,
        split_mid BLOB,
        split_right_id TEXT,
        split_from_id TEXT,
        split_epoch INTEGER NOT NULL DEFAULT 0,
        kv_bytes INTEGER NOT NULL DEFAULT 0,
        table_name TEXT,
        stats_seq INTEGER NOT NULL DEFAULT 0,
        version_clock INTEGER NOT NULL DEFAULT 0,
        outbox_enabled INTEGER NOT NULL DEFAULT 0
      );
    `,
    down: "DROP TABLE IF EXISTS keystone_meta;",
  },
  {
    name: "keystone_shard_0002_kv",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_kv (
        key BLOB PRIMARY KEY,
        value BLOB NOT NULL
      ) WITHOUT ROWID;
    `,
    down: "DROP TABLE IF EXISTS keystone_kv;",
  },
  {
    name: "keystone_shard_0003_outbox",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        key BLOB NOT NULL,
        op TEXT NOT NULL,
        version INTEGER NOT NULL,
        value BLOB
      );
    `,
    down: "DROP TABLE IF EXISTS keystone_outbox;",
  },
  {
    name: "keystone_shard_0004_outbox_key_idx",
    up: "CREATE INDEX IF NOT EXISTS idx_keystone_outbox_key ON keystone_outbox (key);",
    down: "DROP INDEX IF EXISTS idx_keystone_outbox_key;",
  },
  {
    name: "keystone_shard_0005_jurisdiction",
    up: "ALTER TABLE keystone_meta ADD COLUMN jurisdiction TEXT;",
    down: "ALTER TABLE keystone_meta DROP COLUMN jurisdiction;",
  },
  {
    name: "keystone_shard_0006_kv_expires_at",
    up: "ALTER TABLE keystone_kv ADD COLUMN expires_at_ms INTEGER;",
    down: "ALTER TABLE keystone_kv DROP COLUMN expires_at_ms;",
  },
  {
    name: "keystone_shard_0007_kv_expires_idx",
    up: "CREATE INDEX IF NOT EXISTS idx_keystone_kv_expires_at ON keystone_kv (expires_at_ms) WHERE expires_at_ms IS NOT NULL;",
    down: "DROP INDEX IF EXISTS idx_keystone_kv_expires_at;",
  },
  {
    name: "keystone_shard_0008_watch_log",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_watch_log (
        version INTEGER PRIMARY KEY,
        key BLOB NOT NULL,
        op TEXT NOT NULL,
        value BLOB,
        expires_at_ms INTEGER
      ) WITHOUT ROWID;
    `,
    down: "DROP TABLE IF EXISTS keystone_watch_log;",
  },
  {
    name: "keystone_shard_0009_watch_compacted",
    up: "ALTER TABLE keystone_meta ADD COLUMN watch_compacted_through INTEGER NOT NULL DEFAULT 0;",
    down: "ALTER TABLE keystone_meta DROP COLUMN watch_compacted_through;",
  },
  {
    name: "keystone_shard_0010_kv_bytes_dirty",
    up: "ALTER TABLE keystone_meta ADD COLUMN kv_bytes_dirty INTEGER NOT NULL DEFAULT 0;",
    down: "ALTER TABLE keystone_meta DROP COLUMN kv_bytes_dirty;",
  },
  {
    name: "keystone_shard_0011_kv_version",
    up: "ALTER TABLE keystone_kv ADD COLUMN version INTEGER NOT NULL DEFAULT 0;",
    down: "ALTER TABLE keystone_kv DROP COLUMN version;",
  },
  {
    name: "keystone_shard_0012_colocation_depth",
    up: "ALTER TABLE keystone_meta ADD COLUMN colocation_depth INTEGER;",
    down: "ALTER TABLE keystone_meta DROP COLUMN colocation_depth;",
  },
  {
    name: "keystone_shard_0013_blob_gc",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_blob_gc (
        r2_key TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        delete_after_ms INTEGER NOT NULL
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS idx_keystone_blob_gc_due
        ON keystone_blob_gc (delete_after_ms);
    `,
    down: `
      DROP INDEX IF EXISTS idx_keystone_blob_gc_due;
      DROP TABLE IF EXISTS keystone_blob_gc;
    `,
  },
];

// Ordered SQLite migrations for KeystoneRouterDO.
export const keystoneRouterMigrations: DurableMigrations = [
  {
    name: "keystone_router_0001_meta",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_router_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        table_name TEXT NOT NULL
      );
    `,
    down: "DROP TABLE IF EXISTS keystone_router_meta;",
  },
  {
    name: "keystone_router_0002_routes",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_routes (
        split_key BLOB PRIMARY KEY,
        shard_id TEXT NOT NULL
      ) WITHOUT ROWID;
    `,
    down: "DROP TABLE IF EXISTS keystone_routes;",
  },
  {
    name: "keystone_router_0003_shard_stats",
    up: `
      CREATE TABLE IF NOT EXISTS keystone_shard_stats (
        shard_id TEXT PRIMARY KEY,
        lo BLOB NOT NULL,
        hi BLOB,
        status TEXT NOT NULL,
        row_count INTEGER NOT NULL,
        live_bytes INTEGER NOT NULL,
        rps REAL NOT NULL,
        epoch INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      ) WITHOUT ROWID;
    `,
    down: "DROP TABLE IF EXISTS keystone_shard_stats;",
  },
  {
    name: "keystone_router_0004_jurisdiction",
    up: "ALTER TABLE keystone_router_meta ADD COLUMN jurisdiction TEXT;",
    down: "ALTER TABLE keystone_router_meta DROP COLUMN jurisdiction;",
  },
  {
    name: "keystone_router_0005_colocation_depth",
    up: "ALTER TABLE keystone_router_meta ADD COLUMN colocation_depth INTEGER;",
    down: "ALTER TABLE keystone_router_meta DROP COLUMN colocation_depth;",
  },
];

type DurabilityMigrationStorage = Parameters<typeof migrate>[0];

function toSqlValue(value: unknown): SqlValue {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "number" ||
    value instanceof Uint8Array ||
    value instanceof ArrayBuffer
  ) {
    return value;
  }
  throw new TypeError(`Unsupported SQLite binding value: ${typeof value}`);
}

function isNativeDurabilityStorage(
  storage: KeystoneMigrationStorage,
): storage is DurabilityMigrationStorage {
  return "Cursor" in storage.sql && "Statement" in storage.sql;
}

function toDurabilityMigrationStorage(
  storage: KeystoneMigrationStorage,
): DurabilityMigrationStorage {
  if (isNativeDurabilityStorage(storage)) {
    return storage;
  }

  const adaptedSql = {
    get databaseSize(): number {
      return storage.sql.databaseSize ?? 0;
    },
    exec<T extends Record<string, SqlStorageValue>>(
      query: string,
      ...bindings: unknown[]
    ): SqlStorageCursor<T> {
      const normalized = bindings.map(toSqlValue);
      const cursor = storage.sql.exec(query, ...normalized);
      let materialized: T[] | null = null;
      let index = 0;

      const rows = (): T[] => {
        if (materialized === null) {
          // Safe structural narrowing: SQLite adapters return column->SqlStorageValue records.
          materialized = cursor.toArray() as T[];
        }
        return materialized;
      };

      const wrapped: SqlStorageCursor<T> = {
        get columnNames(): string[] {
          const first = rows()[0];
          return first !== undefined ? Object.keys(first) : [];
        },
        get rowsRead(): number {
          return rows().length;
        },
        get rowsWritten(): number {
          return 0;
        },
        toArray(): T[] {
          return rows();
        },
        one(): T {
          return cursor.one() as T;
        },
        raw<U extends SqlStorageValue[]>(): IterableIterator<U> {
          const rawRows = rows().map((row) => Object.values(row) as U);
          return rawRows[Symbol.iterator]();
        },
        next(): IteratorResult<T, undefined> {
          const all = rows();
          if (index < all.length) {
            const value = all[index];
            index += 1;
            if (value !== undefined) {
              return { done: false, value };
            }
          }
          return { done: true, value: undefined };
        },
        close(): void {},
        [Symbol.dispose](): void {},
        [Symbol.iterator](): SqlStorageCursor<T> {
          return wrapped;
        },
      };
      return wrapped;
    },
  };

  return {
    // Only `exec()` is invoked by `durability`'s `migrate()`; native workerd storage
    // takes the uncast fast path in `isNativeDurabilityStorage()` above.
    sql: adaptedSql as unknown as DurabilityMigrationStorage["sql"],
    transactionSync: <T>(fn: () => T): T => storage.transactionSync(fn),
  };
}

// Fast-path check matching `durability`'s `isSchemaCurrent`:
// returns true iff the history table already contains the exact migration names
// and matching `down` scripts, so warm DO wakes pay 1 SQLite read and 0 writes.
export function isKeystoneSchemaCurrent(
  sql: KeystoneSqlStorage,
  table: string,
  migrations: DurableMigrations,
): boolean {
  let rows: Record<string, unknown>[];
  try {
    rows = sql.exec(`SELECT name, down FROM ${table} WHERE capability = 'schema'`).toArray();
  } catch {
    return false;
  }
  if (rows.length !== migrations.length) {
    return false;
  }
  const known = new Map<string, string>(
    migrations.map((migration) => [migration.name, migration.down]),
  );
  return rows.every((row) => {
    const name = row["name"];
    const down = row["down"];
    return typeof name === "string" && typeof down === "string" && known.get(name) === down;
  });
}

// Apply or revert an application migration list using `durability`'s `migrate()`.
// When `options.target` is omitted and history is already current, skips the
// migration transaction completely (1 SQLite read).
export function migrateKeystoneSchema(
  storage: KeystoneMigrationStorage,
  migrations: DurableMigrations,
  options: MigrateOptions = {},
): DurabilityMigrationResult {
  const table = options.table ?? "schema_migrations";
  if (options.target === undefined && isKeystoneSchemaCurrent(storage.sql, table, migrations)) {
    return { applied: [], rolledBack: [] };
  }
  return migrate(toDurabilityMigrationStorage(storage), migrations, { ...options, table });
}

export function createKeystoneMigrationStorage(
  sql: KeystoneSqlStorage,
  tx: KeystoneTransactionHost,
): KeystoneMigrationStorage {
  return {
    sql,
    transactionSync: <T>(fn: () => T): T => tx.transactionSync(fn),
  };
}
