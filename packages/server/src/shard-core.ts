// Pure SQLite state machine for a single KEYSTONE B-link shard DO.
// Directly implements the protocol proved in spec/keystone-shard.spock.

import {
  ColocationDepth,
  Cursor,
  DEFAULT_BLOB_RETIRE_GRACE_MS,
  DEFAULT_MAX_TX_CHECKS,
  DEFAULT_MAX_TX_OPS,
  DEFAULT_TTL_REAP_BATCH_SIZE,
  DEFAULT_WATCH_LOG_MAX_ROWS,
  KEYSTONE_TRACE,
  KeystoneColocationError,
  KeystoneInvalidScanLimitError,
  KeystoneInvalidSplitPointError,
  KeystoneKeyOutOfRangeError,
  KeystoneUninitializedShardError,
  EncodedValue,
  Jurisdiction,
  LamportVersion,
  OrderedTerm,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  decodeBlobRef,
  isBlobRefBytes,
  type CoreTxCheck,
  type CoreTxOp,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type KvEntry,
  type MergeNotice,
  type OutboxEntry,
  type OutboxOp,
  type ScanDirection,
  type ShardCountRangeResult,
  type ShardDropResult,
  type ShardGetResult,
  type ShardMeta,
  type ShardPutResult,
  type ShardRmRangeResult,
  type ShardRmResult,
  type ShardScanPageResult,
  type ShardStatsReport,
  type ShardStatus,
  type ShardTxResult,
  type SplitBlobGcEntry,
  type SplitCopyPayload,
  type SplitNotice,
  type WatchLogEntry,
  type WatchOp,
} from "@keystonedb/shared";
import { DurabilityShard } from "./durability-shard.js";
import {
  createKeystoneMigrationStorage,
  KEYSTONE_SHARD_MIGRATIONS_TABLE,
  keystoneShardMigrations,
  migrateKeystoneSchema,
  type KeystoneMigrationStorage,
  type DurabilityMigrationResult,
} from "./migrations.js";

const ROOT_SHARD_NAME_PREFIX = "keystone:root:";
const DEFAULT_TABLE_NAME = TableName.DEFAULT;
const DEFAULT_SIZE_RETRY_AFTER_MS = 1_000;
// Flush in-memory keystone_meta counters (kv_bytes, version_clock) to SQLite periodically
// and on all structural transitions so hot puts touch only keystone_kv (1 dirty 4 KB page).
const META_FLUSH_INTERVAL = 256;
// Also flush keystone_meta when cumulative absolute kv_bytes delta hits 256 KiB so large
// writes never accumulate unbounded kv_bytes crash drift before the 256-write threshold.
const META_FLUSH_BYTE_DELTA = 256 * 1024;
// Batch-trim keystone_watch_log when cap > 64 to avoid per-write COUNT(*) + DELETE churn.
const WATCH_LOG_TRIM_SLACK = 64;

export interface CorePutOptions {
  readonly expectedSha256?: string;
  readonly expectedVersion?: LamportVersion;
  readonly maxBytes?: number;
  readonly currentBytes?: number;
  readonly retryAfterMs?: number;
  readonly recordOutbox?: boolean;
  readonly maxOutboxRows?: number;
  readonly expiresAtMs?: number | null;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
}

export interface CoreBatchPutItem {
  readonly key: OrderedTerm;
  readonly value: EncodedValue;
  readonly expected?: EncodedValue | null;
  readonly expectedSha256?: string;
  readonly expectedVersion?: LamportVersion;
  readonly recordOutbox?: boolean;
  readonly expiresAtMs?: number | null;
}

export interface CoreBatchPutOptions {
  readonly maxBytes?: number;
  readonly currentBytes?: number;
  readonly retryAfterMs?: number;
  readonly maxOutboxRows?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
  readonly onCommittedEvent?: (event: WatchLogEntry) => void;
}

export interface CoreRmOptions {
  readonly expectedSha256?: string;
  readonly expectedVersion?: LamportVersion;
  readonly recordOutbox?: boolean;
  readonly maxOutboxRows?: number;
  readonly retryAfterMs?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
}

export interface CoreBatchRmItem {
  readonly key: OrderedTerm;
  readonly expected?: EncodedValue;
  readonly expectedSha256?: string;
  readonly expectedVersion?: LamportVersion;
  readonly recordOutbox?: boolean;
}

export interface CoreBatchRmOptions {
  readonly retryAfterMs?: number;
  readonly maxOutboxRows?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
  readonly onCommittedEvent?: (event: WatchLogEntry) => void;
}

export interface CoreRmRangeOptions {
  readonly recordOutbox?: boolean;
  readonly maxOutboxRows?: number;
  readonly retryAfterMs?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
  readonly onCommittedEvent?: (event: WatchLogEntry) => void;
}

export interface CoreTxOptions {
  readonly maxBytes?: number;
  readonly currentBytes?: number;
  readonly retryAfterMs?: number;
  readonly maxOutboxRows?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
  readonly maxChecks?: number;
  readonly maxOps?: number;
  readonly onCommittedEvent?: (event: WatchLogEntry) => void;
}

export interface CoreReapOptions {
  readonly watchLogMaxRows?: number;
  readonly recordWatchLog?: boolean;
  readonly blobRetireGraceMs?: number;
}

export interface BlobGcEntry {
  readonly r2Key: string;
  readonly state: "pending" | "retired";
  readonly deleteAfterMs: number;
}

export interface CoreReapResult {
  readonly reaped: readonly WatchLogEntry[];
  readonly nextDeadlineMs: number | null;
  readonly hasMore: boolean;
}

export type WatchLogReadResult =
  | {
      readonly compacted: true;
      readonly currentVersion: LamportVersion;
    }
  | {
      readonly compacted: false;
      readonly currentVersion: LamportVersion;
      readonly events: readonly WatchLogEntry[];
    };

function toBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return new Uint8Array(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value.slice(0));
  throw new TypeError("Expected BLOB column from SQLite");
}

function toTerm(value: unknown): OrderedTerm {
  return OrderedTerm.parse(toBytes(value));
}

function toNullableTerm(value: unknown): OrderedTerm | null {
  if (value === null || value === undefined) return null;
  return toTerm(value);
}

function toEncodedValue(value: unknown): EncodedValue {
  return EncodedValue.parseStored(toBytes(value));
}

function matchesExpectedValue(
  stored: EncodedValue,
  expected: EncodedValue,
  expectedSha256?: string,
): boolean {
  if (stored.isBlobRef()) {
    const storedRef = stored.asBlobRef()!;
    if (expected.isBlobRef()) {
      const expRef = expected.asBlobRef()!;
      return storedRef.size === expRef.size && storedRef.sha256 === expRef.sha256;
    }
    return (
      expectedSha256 !== undefined &&
      storedRef.size === expected.byteLength &&
      storedRef.sha256 === expectedSha256
    );
  }
  return stored.equals(expected);
}

function toStringOrNull(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") return value;
  throw new TypeError("Expected TEXT or NULL column from SQLite");
}

function toShardStatus(value: unknown): ShardStatus {
  if (
    value === "unused" ||
    value === "active" ||
    value === "splitting" ||
    value === "merging" ||
    value === "retired"
  ) {
    return value;
  }
  throw new TypeError(`Invalid shard status in SQLite: ${String(value)}`);
}

function toNumber(value: unknown): number {
  if (typeof value === "number") return value;
  throw new TypeError("Expected INTEGER column from SQLite");
}

function toNullableNumber(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "number") return value;
  throw new TypeError("Expected INTEGER or NULL column from SQLite");
}

function toOutboxOp(value: unknown): OutboxOp {
  if (value === "put" || value === "rm" || value === "expire") return value;
  throw new TypeError(`Invalid outbox op in SQLite: ${String(value)}`);
}

function toWatchOp(value: unknown): WatchOp {
  if (value === "put" || value === "rm" || value === "expire") return value;
  throw new TypeError(`Invalid watch op in SQLite: ${String(value)}`);
}

export class KeystoneShardCore {
  static rootName(table: TableName | string): string {
    return `${ROOT_SHARD_NAME_PREFIX}${TableName.parse(table)}`;
  }

  static migrate(
    storage: KeystoneMigrationStorage,
    target?: string | null,
  ): DurabilityMigrationResult {
    return migrateKeystoneSchema(storage, keystoneShardMigrations, {
      table: KEYSTONE_SHARD_MIGRATIONS_TABLE,
      ...(target !== undefined ? { target } : {}),
    });
  }

  private readonly shardId: ShardId;
  private readonly sql: KeystoneSqlStorage;
  private readonly txHost: KeystoneTransactionHost;
  private lastNowMs = 0;

  // In-memory hot metadata hydrated lazily on first access from keystone_meta so hot writes
  // avoid dirtying the keystone_meta SQLite page on every put()/rm().
  private hotMetaLoaded = false;
  private cachedKvBytes = 0;
  private cachedVersionClock: LamportVersion = LamportVersion.parse(0);
  private persistedVersionClock: LamportVersion = LamportVersion.parse(0);
  private cachedOutboxEnabled = false;
  private cachedWatchCompactedThrough: LamportVersion = LamportVersion.parse(0);
  private cachedTableName: TableName | null = null;
  private cachedJurisdiction: Jurisdiction | null = null;
  private cachedColocationDepth: ColocationDepth | null = null;
  private cachedStatsSeq = 0;
  private cachedWatchLogCount: number | null = null;
  private unflushedMetaWrites = 0;
  private unflushedMetaBytes = 0;
  // True once we have persisted a watch_compacted_through fence during an idle (0-watcher) period.
  private watchGapPersisted = false;
  // True once sqlite keystone_meta.kv_bytes_dirty = 1 has been persisted for the current write window,
  // guaranteeing exact kv_bytes recovery on unclean DO eviction while keeping hot writes 1-page.
  private kvBytesDirtyPersisted = false;

  constructor(shardId: ShardId, sql: KeystoneSqlStorage, tx: KeystoneTransactionHost) {
    this.shardId = shardId;
    this.sql = sql;
    this.txHost = tx;
    this.initSchema();
  }

  private effectiveNowMs(nowMs?: number): number {
    const candidate = nowMs ?? Date.now();
    if (candidate > this.lastNowMs) {
      this.lastNowMs = candidate;
    }
    return this.lastNowMs;
  }

  private initSchema(): void {
    const migResult = KeystoneShardCore.migrate(
      createKeystoneMigrationStorage(this.sql, this.txHost),
    );
    if (migResult.applied.length > 0 || migResult.rolledBack.length > 0) {
      this.ensureMetaColumns();
    }
    // Read-only fast path: avoid COUNT(*) or write locks on cold wakes once keystone_meta exists.
    const hasMeta =
      this.sql.exec("SELECT 1 FROM keystone_meta WHERE id = 1 LIMIT 1").toArray().length > 0;
    if (!hasMeta) {
      this.sql.exec(
        `INSERT INTO keystone_meta (
           id, status, lo, hi, right_shard_id, split_mid, split_right_id,
           split_from_id, split_epoch, kv_bytes, table_name, stats_seq,
           version_clock, outbox_enabled, watch_compacted_through
         )
         VALUES (1, 'unused', ?, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, 0, 0, 0, 0)`,
        OrderedTerm.EMPTY.toBytes(),
      );
    }
  }

  private invalidateHotMeta(): void {
    this.hotMetaLoaded = false;
    this.persistedVersionClock = LamportVersion.ZERO;
    this.cachedWatchLogCount = null;
    this.unflushedMetaWrites = 0;
    this.unflushedMetaBytes = 0;
    this.watchGapPersisted = false;
    this.kvBytesDirtyPersisted = false;
  }

  // Runs a mutating SQLite transaction and invalidates in-memory hot-meta caches if
  // the transaction rolls back so RAM caches can never diverge from SQLite state.
  private runMutatingTx<T>(fn: () => T): T {
    try {
      return this.txHost.transactionSync(fn);
    } catch (err) {
      this.invalidateHotMeta();
      throw err;
    }
  }

  private hydrateHotMeta(): void {
    if (this.hotMetaLoaded) return;
    const row = this.sql
      .exec(
        `SELECT kv_bytes, kv_bytes_dirty, version_clock, outbox_enabled, watch_compacted_through,
                table_name, jurisdiction, colocation_depth, stats_seq
         FROM keystone_meta WHERE id = 1`,
      )
      .one();
    const persistedClock = toNumber(row["version_clock"]);
    // Crash-safe Lamport clock recovery: also check max version in watch_log and outbox
    // in case unflushed in-memory writes committed before DO eviction.
    const maxWatchRow = this.sql
      .exec("SELECT COALESCE(MAX(version), 0) AS max_v FROM keystone_watch_log")
      .one();
    const maxOutboxRow = this.sql
      .exec("SELECT COALESCE(MAX(version), 0) AS max_v FROM keystone_outbox")
      .one();

    const kvBytesDirty = toNumber(row["kv_bytes_dirty"]) !== 0;
    let maxKvVersion = 0;
    if (kvBytesDirty) {
      const exactRow = this.sql
        .exec(
          "SELECT COALESCE(SUM(LENGTH(key) + LENGTH(value)), 0) AS total, COALESCE(MAX(version), 0) AS max_v FROM keystone_kv",
        )
        .one();
      this.cachedKvBytes = toNumber(exactRow["total"]);
      maxKvVersion = toNumber(exactRow["max_v"]);
      this.kvBytesDirtyPersisted = true;
    } else {
      this.cachedKvBytes = toNumber(row["kv_bytes"]);
      this.kvBytesDirtyPersisted = false;
    }
    const recoveredClock = Math.max(
      persistedClock,
      toNumber(maxWatchRow["max_v"]),
      toNumber(maxOutboxRow["max_v"]),
      maxKvVersion,
    );
    this.persistedVersionClock = LamportVersion.parse(persistedClock);
    this.cachedVersionClock = LamportVersion.parse(recoveredClock);
    this.cachedOutboxEnabled = toNumber(row["outbox_enabled"]) !== 0;
    this.cachedWatchCompactedThrough = LamportVersion.parse(
      toNumber(row["watch_compacted_through"]),
    );
    const rawTable = toStringOrNull(row["table_name"]);
    this.cachedTableName =
      rawTable !== null && rawTable.length > 0 ? TableName.parse(rawTable) : null;
    this.cachedJurisdiction = Jurisdiction.parseNullable(toStringOrNull(row["jurisdiction"]));
    this.cachedColocationDepth = ColocationDepth.parseNullable(
      toNullableNumber(row["colocation_depth"]),
    );
    this.cachedStatsSeq = toNumber(row["stats_seq"]);
    this.unflushedMetaWrites = 0;
    this.unflushedMetaBytes = 0;
    this.watchGapPersisted = false;
    this.hotMetaLoaded = true;
  }

  private flushHotMetaInTx(keepDirty = false): void {
    if (!this.hotMetaLoaded) return;
    this.sql.exec(
      `UPDATE keystone_meta
       SET kv_bytes = ?, kv_bytes_dirty = ?, version_clock = ?, outbox_enabled = ?,
           watch_compacted_through = MAX(watch_compacted_through, ?)
       WHERE id = 1`,
      this.cachedKvBytes,
      keepDirty ? 1 : 0,
      this.cachedVersionClock,
      this.cachedOutboxEnabled ? 1 : 0,
      this.cachedWatchCompactedThrough,
    );
    this.persistedVersionClock = this.cachedVersionClock;
    this.kvBytesDirtyPersisted = keepDirty;
    this.unflushedMetaWrites = 0;
    this.unflushedMetaBytes = 0;
  }

  private markKvBytesDirtyInTx(): void {
    if (this.kvBytesDirtyPersisted) return;
    this.sql.exec("UPDATE keystone_meta SET kv_bytes_dirty = 1 WHERE id = 1");
    this.kvBytesDirtyPersisted = true;
  }

  // Persist pending in-memory hot metadata counters (kv_bytes, version_clock, compaction fence).
  flushMeta(): void {
    if (!this.hotMetaLoaded || (this.unflushedMetaWrites === 0 && this.unflushedMetaBytes === 0)) {
      return;
    }
    this.runMutatingTx(() => {
      this.flushHotMetaInTx();
    });
  }

  // Called when a watcher connects so any previously skipped (idle) writes are fenced
  // cleanly in watch_compacted_through before watch-log recording resumes.
  markWatchActive(): void {
    this.hydrateHotMeta();
    if (this.watchGapPersisted || this.unflushedMetaWrites > 0 || this.unflushedMetaBytes > 0) {
      this.runMutatingTx(() => {
        if (this.watchGapPersisted && this.cachedVersionClock > this.cachedWatchCompactedThrough) {
          this.cachedWatchCompactedThrough = this.cachedVersionClock;
        }
        this.flushHotMetaInTx();
      });
      this.watchGapPersisted = false;
    }
  }

  // Upgrade existing pre-migration SQLite instances safely without losing data.
  private ensureMetaColumns(): void {
    const columns = new Set(
      this.sql
        .exec("PRAGMA table_info(keystone_meta)")
        .toArray()
        .map((row) => (typeof row["name"] === "string" ? row["name"] : "")),
    );
    if (!columns.has("kv_bytes")) {
      this.sql.exec("ALTER TABLE keystone_meta ADD COLUMN kv_bytes INTEGER NOT NULL DEFAULT 0");
      this.recomputeKvBytes();
    }
    if (!columns.has("table_name")) {
      this.sql.exec("ALTER TABLE keystone_meta ADD COLUMN table_name TEXT");
    }
    if (!columns.has("stats_seq")) {
      this.sql.exec("ALTER TABLE keystone_meta ADD COLUMN stats_seq INTEGER NOT NULL DEFAULT 0");
    }
    if (!columns.has("version_clock")) {
      this.sql.exec(
        "ALTER TABLE keystone_meta ADD COLUMN version_clock INTEGER NOT NULL DEFAULT 0",
      );
    }
    if (!columns.has("outbox_enabled")) {
      this.sql.exec(
        "ALTER TABLE keystone_meta ADD COLUMN outbox_enabled INTEGER NOT NULL DEFAULT 0",
      );
    }
    if (!columns.has("jurisdiction")) {
      this.sql.exec("ALTER TABLE keystone_meta ADD COLUMN jurisdiction TEXT");
    }
    if (!columns.has("watch_compacted_through")) {
      this.sql.exec(
        "ALTER TABLE keystone_meta ADD COLUMN watch_compacted_through INTEGER NOT NULL DEFAULT 0",
      );
    }
    if (!columns.has("kv_bytes_dirty")) {
      this.sql.exec(
        "ALTER TABLE keystone_meta ADD COLUMN kv_bytes_dirty INTEGER NOT NULL DEFAULT 0",
      );
    }
    if (!columns.has("colocation_depth")) {
      this.sql.exec("ALTER TABLE keystone_meta ADD COLUMN colocation_depth INTEGER");
    }
    const kvColumns = new Set(
      this.sql
        .exec("PRAGMA table_info(keystone_kv)")
        .toArray()
        .map((row) => (typeof row["name"] === "string" ? row["name"] : "")),
    );
    if (!kvColumns.has("version")) {
      this.sql.exec("ALTER TABLE keystone_kv ADD COLUMN version INTEGER NOT NULL DEFAULT 0");
    }
  }

  private recomputeKvBytes(): number {
    const row = this.sql
      .exec("SELECT COALESCE(SUM(LENGTH(key) + LENGTH(value)), 0) AS total FROM keystone_kv")
      .one();
    const total = toNumber(row["total"]);
    this.sql.exec("UPDATE keystone_meta SET kv_bytes = ?, kv_bytes_dirty = 0 WHERE id = 1", total);
    this.kvBytesDirtyPersisted = false;
    if (this.hotMetaLoaded) {
      this.cachedKvBytes = total;
    }
    return total;
  }

  meta(): ShardMeta {
    const row = this.sql
      .exec(
        "SELECT status, lo, hi, right_shard_id, split_mid, split_right_id, split_from_id FROM keystone_meta WHERE id = 1",
      )
      .one();
    const status = toShardStatus(row["status"]);
    const splitMid = toNullableTerm(row["split_mid"]);
    const rawSplitRightId = toStringOrNull(row["split_right_id"]);
    const rawRightShardId = toStringOrNull(row["right_shard_id"]);
    const rawSplitFromId = toStringOrNull(row["split_from_id"]);
    const split =
      status === "splitting" && splitMid !== null && rawSplitRightId !== null
        ? { mid: splitMid, rightShardId: ShardId.parse(rawSplitRightId) }
        : null;
    const retiredIntoShardId =
      status === "retired" && rawSplitFromId !== null ? ShardId.parse(rawSplitFromId) : null;
    return {
      status,
      lo: toTerm(row["lo"]),
      hi: toNullableTerm(row["hi"]),
      rightShardId: rawRightShardId !== null ? ShardId.parse(rawRightShardId) : null,
      split,
      ...(retiredIntoShardId !== null ? { retiredIntoShardId } : {}),
    };
  }

  splitEpoch(): StatsEpoch {
    const row = this.sql.exec("SELECT split_epoch FROM keystone_meta WHERE id = 1").one();
    return StatsEpoch.parse(toNumber(row["split_epoch"]));
  }

  // Advance split_epoch when a scheduled durable split completes as a no-op (e.g. a shard
  // shrank below 2 rows or held only 1 colocation group), preventing permanent lockout of
  // future auto-split calls keyed by `split:${table}:${epoch}`.
  bumpSplitEpoch(): StatsEpoch {
    return this.runMutatingTx(() => {
      this.sql.exec("UPDATE keystone_meta SET split_epoch = split_epoch + 1 WHERE id = 1");
      return this.splitEpoch();
    });
  }

  // O(1) check (2 B-tree seeks) for whether this shard holds keys in at least 2 distinct
  // colocation groups (or >= 2 rows when colocationDepth is unset).
  hasMultipleColocationGroups(): boolean {
    const depth = this.colocationDepth();
    if (depth === null) {
      return this.rowCount() >= 2;
    }
    const firstRow = this.sql
      .exec("SELECT key FROM keystone_kv ORDER BY key ASC LIMIT 1")
      .toArray()[0];
    if (firstRow === undefined) return false;
    const firstGroup = toTerm(firstRow["key"]).prefixOfDepth(depth);
    if (firstGroup === null) return false;
    const range = Cursor.prefixRange(firstGroup);
    if (range.end === null) return false;
    return (
      this.sql
        .exec("SELECT 1 FROM keystone_kv WHERE key >= ? LIMIT 1", range.end.toBytes())
        .toArray().length > 0
    );
  }

  // O(1) helper (2 B-tree seeks): when colocationDepth is set and every row on this shard
  // belongs to a single colocation group, returns that group's prefix; otherwise returns null
  // (either empty shard or >= 2 groups).
  soleColocationGroup(): OrderedTerm | null {
    const depth = this.colocationDepth();
    if (depth === null) return null;
    const firstRow = this.sql
      .exec("SELECT key FROM keystone_kv ORDER BY key ASC LIMIT 1")
      .toArray()[0];
    if (firstRow === undefined) return null;
    const firstGroup = toTerm(firstRow["key"]).prefixOfDepth(depth);
    if (firstGroup === null) return null;
    const range = Cursor.prefixRange(firstGroup);
    if (range.end === null) return firstGroup;
    const hasAnother =
      this.sql
        .exec("SELECT 1 FROM keystone_kv WHERE key >= ? LIMIT 1", range.end.toBytes())
        .toArray().length > 0;
    return hasAnother ? null : firstGroup;
  }

  kvBytes(): number {
    this.hydrateHotMeta();
    return this.cachedKvBytes;
  }

  versionClock(): LamportVersion {
    this.hydrateHotMeta();
    return this.cachedVersionClock;
  }

  watchCompactedThrough(): LamportVersion {
    this.hydrateHotMeta();
    return this.cachedWatchCompactedThrough;
  }

  // Earliest pending TTL expiration timestamp on this shard, or null if no TTL keys exist.
  // When `exclusiveUpperBound` is provided (e.g. split.mid during a split), frozen keys
  // >= exclusiveUpperBound are excluded so reapTtl never spin-loops on frozen expired keys.
  nextTtlDeadlineMs(exclusiveUpperBound?: OrderedTerm): number | null {
    const row =
      exclusiveUpperBound !== undefined
        ? this.sql
            .exec(
              "SELECT MIN(expires_at_ms) AS next_exp FROM keystone_kv WHERE expires_at_ms IS NOT NULL AND key < ?",
              exclusiveUpperBound.toBytes(),
            )
            .one()
        : this.sql
            .exec(
              "SELECT MIN(expires_at_ms) AS next_exp FROM keystone_kv WHERE expires_at_ms IS NOT NULL",
            )
            .one();
    return toNullableNumber(row["next_exp"]);
  }

  private recordWatchEventInTx(
    version: LamportVersion,
    keyBytes: Uint8Array,
    op: WatchOp,
    valueBytes: Uint8Array | null,
    expiresAtMs: number | null,
    maxRows: number,
    recordWatchLog: boolean,
  ): boolean {
    if (!recordWatchLog) {
      // No active/recent watchers: skip keystone_watch_log INSERT completely.
      // Persist watch_compacted_through ONCE at the start of an idle gap so any
      // stale watcher reconnecting after a crash still receives resync_required.
      if (version > this.cachedWatchCompactedThrough) {
        this.cachedWatchCompactedThrough = version;
      }
      if (!this.watchGapPersisted) {
        this.watchGapPersisted = true;
        return true; // signal caller to flush hot meta once
      }
      return false;
    }

    this.watchGapPersisted = false;
    const cap = Math.max(1, maxRows);
    this.sql.exec(
      "INSERT INTO keystone_watch_log (version, key, op, value, expires_at_ms) VALUES (?, ?, ?, ?, ?)",
      version,
      keyBytes,
      op,
      valueBytes,
      expiresAtMs,
    );
    if (this.cachedWatchLogCount === null) {
      const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_watch_log").one();
      this.cachedWatchLogCount = toNumber(countRow["cnt"]);
    } else {
      this.cachedWatchLogCount += 1;
    }
    const trimSlack = cap > WATCH_LOG_TRIM_SLACK ? WATCH_LOG_TRIM_SLACK : 0;
    const excess = this.cachedWatchLogCount - cap;
    if (excess > trimSlack) {
      const oldest = this.sql
        .exec("SELECT version FROM keystone_watch_log ORDER BY version ASC LIMIT ?", excess)
        .toArray();
      const lastTrimmed = oldest.at(-1);
      if (lastTrimmed !== undefined) {
        const cutoff = LamportVersion.parse(toNumber(lastTrimmed["version"]));
        this.sql.exec("DELETE FROM keystone_watch_log WHERE version <= ?", cutoff);
        this.cachedWatchLogCount = Math.max(0, this.cachedWatchLogCount - oldest.length);
        if (cutoff > this.cachedWatchCompactedThrough) {
          this.cachedWatchCompactedThrough = cutoff;
        }
        return true; // flush watch_compacted_through with the trim
      }
    }
    return false;
  }

  // Read retained watch events strictly after `afterVersion` matching [prefixStart, prefixEnd).
  // Returns `{ compacted: true }` when the ring buffer has trimmed past `afterVersion`.
  readWatchLogSince(
    afterVersion: LamportVersion,
    prefixStart: OrderedTerm,
    prefixEnd: Cursor | null,
    limit = DEFAULT_WATCH_LOG_MAX_ROWS,
  ): WatchLogReadResult {
    this.hydrateHotMeta();
    const currentVersion = this.cachedVersionClock;
    const compactedThrough = this.cachedWatchCompactedThrough;
    if (afterVersion < compactedThrough || afterVersion > currentVersion) {
      return { compacted: true, currentVersion };
    }
    const fetchLimit = limit + 1;
    const rows =
      prefixEnd === null
        ? this.sql
            .exec(
              `SELECT version, key, op, value, expires_at_ms
               FROM keystone_watch_log
               WHERE version > ? AND key >= ?
               ORDER BY version ASC
               LIMIT ?`,
              afterVersion,
              prefixStart.toBytes(),
              fetchLimit,
            )
            .toArray()
        : this.sql
            .exec(
              `SELECT version, key, op, value, expires_at_ms
               FROM keystone_watch_log
               WHERE version > ? AND key >= ? AND key < ?
               ORDER BY version ASC
               LIMIT ?`,
              afterVersion,
              prefixStart.toBytes(),
              prefixEnd.toBytes(),
              fetchLimit,
            )
            .toArray();
    // If more retained events match than `limit` allows (e.g. during batch-trim slack),
    // trigger a clean resync instead of silently truncating the tail of the replay window.
    if (rows.length > limit) {
      return { compacted: true, currentVersion };
    }
    const events: WatchLogEntry[] = rows.map((row) => ({
      version: LamportVersion.parse(toNumber(row["version"])),
      key: toTerm(row["key"]),
      op: toWatchOp(row["op"]),
      value:
        row["value"] === null || row["value"] === undefined ? null : toEncodedValue(row["value"]),
      expiresAtMs: toNullableNumber(row["expires_at_ms"]),
    }));
    return { compacted: false, currentVersion, events };
  }

  // Reap up to `limit` expired keys on this shard, respecting split write freezes.
  // Atomically updates `kv_bytes`, bumps `version_clock`, and writes `op: "expire"`
  // to both `keystone_outbox` (when enabled) and `keystone_watch_log`.
  reapExpired(
    nowMs?: number,
    limit = DEFAULT_TTL_REAP_BATCH_SIZE,
    options?: CoreReapOptions,
  ): CoreReapResult {
    if (!Number.isSafeInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }
    const now = this.effectiveNowMs(nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const outcome = this.runMutatingTx((): CoreReapResult => {
      const meta = this.meta();
      if (meta.status === "unused" || meta.status === "retired") {
        return { reaped: [], nextDeadlineMs: null, hasMore: false };
      }

      const activeUpperBound =
        meta.status === "splitting" && meta.split !== null ? meta.split.mid : undefined;
      const fetchLimit = limit + 1;
      const rows =
        activeUpperBound !== undefined
          ? this.sql
              .exec(
                `SELECT key, value FROM keystone_kv
                 WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= ? AND key < ?
                 ORDER BY expires_at_ms ASC, key ASC
                 LIMIT ?`,
                now,
                activeUpperBound.toBytes(),
                fetchLimit,
              )
              .toArray()
          : this.sql
              .exec(
                `SELECT key, value FROM keystone_kv
                 WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= ?
                 ORDER BY expires_at_ms ASC, key ASC
                 LIMIT ?`,
                now,
                fetchLimit,
              )
              .toArray();

      const hasMore = rows.length > limit;
      const batch = hasMore ? rows.slice(0, limit) : rows;
      if (batch.length === 0) {
        return {
          reaped: [],
          nextDeadlineMs: this.nextTtlDeadlineMs(activeUpperBound),
          hasMore: false,
        };
      }

      this.hydrateHotMeta();
      let kvBytes = this.cachedKvBytes;
      let version = this.cachedVersionClock;
      const shouldOutbox = this.cachedOutboxEnabled;
      const recordWatchLog = options?.recordWatchLog ?? true;

      const reaped: WatchLogEntry[] = [];
      const retireAt = now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS);
      for (const row of batch) {
        const keyBytes = toBytes(row["key"]);
        const valueBytes = toBytes(row["value"]);
        const keyTerm = OrderedTerm.parse(keyBytes);
        this.sql.exec("DELETE FROM keystone_kv WHERE key = ?", keyBytes);
        this.retireBlobBytesInTx(valueBytes, retireAt);
        kvBytes = Math.max(0, kvBytes - (keyBytes.byteLength + valueBytes.byteLength));
        version = LamportVersion.next(version);
        if (shouldOutbox) {
          this.sql.exec(
            "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'expire', ?, NULL)",
            keyBytes,
            version,
          );
        }
        this.recordWatchEventInTx(
          version,
          keyBytes,
          "expire",
          null,
          null,
          watchCap,
          recordWatchLog,
        );
        reaped.push({
          version,
          key: keyTerm,
          op: "expire",
          value: null,
          expiresAtMs: null,
        });
      }

      this.cachedKvBytes = kvBytes;
      this.cachedVersionClock = version;
      this.flushHotMetaInTx();
      return {
        reaped,
        nextDeadlineMs: this.nextTtlDeadlineMs(activeUpperBound),
        hasMore,
      };
    });

    for (const entry of outcome.reaped) {
      KEYSTONE_TRACE.emit("keystone-ttl", "reap_key", {
        shardId: this.shardId,
        key: entry.key.toBytes(),
        version: entry.version,
      });
    }
    return outcome;
  }

  outboxEnabled(): boolean {
    this.hydrateHotMeta();
    return this.cachedOutboxEnabled;
  }

  enableOutbox(): void {
    this.hydrateHotMeta();
    if (this.cachedOutboxEnabled) return;
    this.runMutatingTx(() => {
      this.cachedOutboxEnabled = true;
      this.flushHotMetaInTx();
    });
  }

  outboxCount(): number {
    const row = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_outbox").one();
    return toNumber(row["cnt"]);
  }

  readOutbox(limit = 100): readonly OutboxEntry[] {
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }
    const rows = this.sql
      .exec(
        "SELECT seq, key, op, version, value FROM keystone_outbox ORDER BY seq ASC LIMIT ?",
        limit,
      )
      .toArray();
    return rows.map((row) => ({
      seq: OutboxSeq.parse(toNumber(row["seq"])),
      key: toTerm(row["key"]),
      op: toOutboxOp(row["op"]),
      version: LamportVersion.parse(toNumber(row["version"])),
      value:
        row["value"] === null || row["value"] === undefined ? null : toEncodedValue(row["value"]),
    }));
  }

  ackOutbox(seqs: readonly OutboxSeq[]): number {
    if (seqs.length === 0) return 0;
    return this.runMutatingTx(() => {
      // Hydrate BEFORE deleting outbox rows so a cold shard recovers MAX(keystone_outbox.version)
      // and flushes it durably into keystone_meta.version_clock in this transaction.
      this.hydrateHotMeta();
      let deleted = 0;
      for (const seq of seqs) {
        const exists = this.sql
          .exec("SELECT seq FROM keystone_outbox WHERE seq = ?", seq)
          .toArray();
        if (exists[0] !== undefined) {
          this.sql.exec("DELETE FROM keystone_outbox WHERE seq = ?", seq);
          deleted += 1;
        }
      }
      // Persist buffered version_clock before deleting outbox rows so DO eviction can never
      // regress Lamport versions below already-acked secondary index writes.
      if (deleted > 0) {
        this.flushHotMetaInTx();
      }
      return deleted;
    });
  }

  // Increment monotonic per-epoch stats_seq in RAM and snapshot telemetry for KeystoneRouterDO.
  // Keeps stats reporting 100% read-only on SQLite (0 WAL frames / 0 SRS commits).
  nextStatsReport(liveBytes: number, rps: number, updatedAtMs: number): ShardStatsReport {
    this.hydrateHotMeta();
    this.cachedStatsSeq += 1;
    const meta = this.meta();
    return {
      shardId: this.shardId,
      lo: meta.lo,
      hi: meta.hi,
      status: meta.status,
      rowCount: this.rowCount(),
      liveBytes,
      rps,
      epoch: this.splitEpoch(),
      seq: StatsSeq.parse(this.cachedStatsSeq),
      updatedAtMs: this.effectiveNowMs(updatedAtMs),
    };
  }

  // Live SQLite storage footprint excluding reusable freelist pages left behind by DELETE
  // (commitSplit / rm). Prevents infinite split loops and permanent SHARD_SIZE_LIMIT on
  // half-empty or empty shards when SQLite retains its historical high-water databaseSize.
  liveStorageBytes(): number {
    const kv = this.kvBytes();
    const rawDbSize = this.sql.databaseSize;
    if (typeof rawDbSize !== "number" || !Number.isFinite(rawDbSize) || rawDbSize <= 0) {
      return kv;
    }
    try {
      const freeRow = this.sql.exec("PRAGMA freelist_count").toArray()[0];
      const pageRow = this.sql.exec("PRAGMA page_size").toArray()[0];
      const freelistCount =
        typeof freeRow?.["freelist_count"] === "number" ? freeRow["freelist_count"] : 0;
      const pageSize = typeof pageRow?.["page_size"] === "number" ? pageRow["page_size"] : 0;
      if (pageSize > 0) {
        const livePagesBytes = Math.max(0, rawDbSize - freelistCount * pageSize);
        return Math.max(kv, livePagesBytes);
      }
    } catch {
      // Restricted SQLite runtimes may disallow PRAGMA freelist_count/page_size;
      // fall back to exact tracked kvBytes so deleted pages never cause permanent lockouts.
      return kv;
    }
    return kv;
  }

  // Fast read-only routing check used before load tracking and queue-lateness shedding
  // so stale clients targeting moved keys immediately receive MOVED instead of OVERLOADED.
  movedFor(target: OrderedTerm | Cursor): {
    readonly ok: false;
    readonly code: "MOVED";
    readonly splitKey: OrderedTerm;
    readonly rightShardId: ShardId;
  } | null {
    const meta = this.meta();
    if (meta.status === "unused") return null;
    return this.movedIfPastHi(target, meta);
  }

  // Direction-aware routing check for scans:
  // - asc: MOVED when startBound >= shard.hi
  // - desc: MOVED when endBound is unbounded (null) or endBound > shard.hi
  movedForScan(
    startBound: Cursor,
    endBound: Cursor | null,
    direction: ScanDirection = "asc",
  ): {
    readonly ok: false;
    readonly code: "MOVED";
    readonly splitKey: OrderedTerm;
    readonly rightShardId: ShardId;
  } | null {
    const meta = this.meta();
    if (meta.status === "unused") return null;
    return direction === "desc"
      ? this.movedIfPastHiDesc(endBound, meta)
      : this.movedIfPastHi(startBound, meta);
  }

  persistedTableName(): TableName | null {
    this.hydrateHotMeta();
    return this.cachedTableName;
  }

  tableName(): TableName {
    return this.persistedTableName() ?? DEFAULT_TABLE_NAME;
  }

  jurisdiction(): Jurisdiction | null {
    this.hydrateHotMeta();
    return this.cachedJurisdiction;
  }

  colocationDepth(): ColocationDepth | null {
    this.hydrateHotMeta();
    return this.cachedColocationDepth;
  }

  setColocationDepth(depth: ColocationDepth | null): void {
    if (depth === null) return;
    this.hydrateHotMeta();
    if (this.cachedColocationDepth === depth) return;
    if (this.cachedColocationDepth !== null) {
      throw new KeystoneColocationError(
        `Shard ${this.shardId} has immutable colocationDepth=${this.cachedColocationDepth}, cannot set colocationDepth=${depth}`,
      );
    }
    const meta = this.meta();
    if (!meta.lo.isEmpty() || meta.hi !== null || this.rowCount() > 0) {
      throw new KeystoneColocationError(
        `Cannot retroactively set colocationDepth=${depth} on non-empty or already-split shard ${this.shardId}`,
      );
    }
    this.runMutatingTx(() => {
      this.sql.exec(
        "UPDATE keystone_meta SET colocation_depth = COALESCE(colocation_depth, ?) WHERE id = 1",
        depth,
      );
    });
    this.cachedColocationDepth = depth;
  }

  private assertKeyFitsColocation(key: OrderedTerm): void {
    const depth = this.cachedColocationDepth;
    if (depth === null) return;
    if (key.prefixOfDepth(depth) === null) {
      throw new KeystoneColocationError(
        `Key must have at least ${depth} tuple elements for table colocationDepth=${depth}`,
      );
    }
  }

  setJurisdiction(jurisdiction: Jurisdiction | null): void {
    if (jurisdiction === null) return;
    this.hydrateHotMeta();
    if (this.cachedJurisdiction !== null) return;
    this.runMutatingTx(() => {
      this.sql.exec(
        "UPDATE keystone_meta SET jurisdiction = COALESCE(jurisdiction, ?) WHERE id = 1",
        jurisdiction,
      );
    });
    this.cachedJurisdiction = jurisdiction;
  }

  isUnsettledSnapshot(): boolean {
    const row = this.sql.exec("SELECT status, split_from_id FROM keystone_meta WHERE id = 1").one();
    const status = toShardStatus(row["status"]);
    const splitFromId = toStringOrNull(row["split_from_id"]);
    return status === "splitting" && splitFromId !== null && splitFromId !== this.shardId;
  }

  setTableName(table: TableName): void {
    this.hydrateHotMeta();
    if (this.cachedTableName === table) return;
    this.runMutatingTx(() => {
      this.sql.exec("UPDATE keystone_meta SET table_name = ? WHERE id = 1", table);
    });
    this.cachedTableName = table;
  }

  // Initialize shard 0 as the root leaf covering [-inf, +inf). Idempotent.
  initRoot(
    table?: TableName,
    jurisdiction?: Jurisdiction | null,
    colocationDepth?: ColocationDepth | null,
  ): void {
    this.hydrateHotMeta();
    const current = this.meta();
    if (
      colocationDepth !== undefined &&
      colocationDepth !== null &&
      this.cachedColocationDepth !== null &&
      this.cachedColocationDepth !== colocationDepth
    ) {
      throw new KeystoneColocationError(
        `Shard ${this.shardId} has immutable colocationDepth=${this.cachedColocationDepth}, cannot init with colocationDepth=${colocationDepth}`,
      );
    }
    const needsTable = table !== undefined && this.cachedTableName === null;
    const needsJurisdiction =
      jurisdiction !== undefined && jurisdiction !== null && this.cachedJurisdiction === null;
    const needsColocation =
      colocationDepth !== undefined &&
      colocationDepth !== null &&
      this.cachedColocationDepth === null;
    if (needsColocation && current.status !== "unused") {
      if (!current.lo.isEmpty() || current.hi !== null || this.rowCount() > 0) {
        throw new KeystoneColocationError(
          `Cannot retroactively set colocationDepth=${colocationDepth} on non-empty or already-split shard ${this.shardId}`,
        );
      }
    }
    if (current.status !== "unused" && !needsTable && !needsJurisdiction && !needsColocation) {
      return;
    }
    this.runMutatingTx(() => {
      if (current.status !== "unused") {
        if (needsTable) {
          this.sql.exec(
            "UPDATE keystone_meta SET table_name = COALESCE(table_name, ?) WHERE id = 1",
            table,
          );
          this.cachedTableName = table;
        }
        if (needsJurisdiction) {
          this.sql.exec(
            "UPDATE keystone_meta SET jurisdiction = COALESCE(jurisdiction, ?) WHERE id = 1",
            jurisdiction,
          );
          this.cachedJurisdiction = jurisdiction;
        }
        if (needsColocation) {
          this.sql.exec(
            "UPDATE keystone_meta SET colocation_depth = COALESCE(colocation_depth, ?) WHERE id = 1",
            colocationDepth,
          );
          this.cachedColocationDepth = colocationDepth;
        }
        return;
      }
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', lo = ?, hi = NULL, right_shard_id = NULL,
             split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             table_name = COALESCE(?, table_name),
             jurisdiction = COALESCE(?, jurisdiction),
             colocation_depth = COALESCE(?, colocation_depth)
         WHERE id = 1`,
        OrderedTerm.EMPTY.toBytes(),
        table ?? null,
        jurisdiction ?? null,
        colocationDepth ?? null,
      );
      if (table !== undefined && this.cachedTableName === null) {
        this.cachedTableName = table;
      }
      if (jurisdiction !== undefined && jurisdiction !== null && this.cachedJurisdiction === null) {
        this.cachedJurisdiction = jurisdiction;
      }
      if (
        colocationDepth !== undefined &&
        colocationDepth !== null &&
        this.cachedColocationDepth === null
      ) {
        this.cachedColocationDepth = colocationDepth;
      }
    });
  }

  rowCount(): number {
    const row = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_kv").one();
    return toNumber(row["cnt"]);
  }

  private movedIfPastHi(
    target: OrderedTerm | Cursor,
    meta: ShardMeta,
  ): {
    readonly ok: false;
    readonly code: "MOVED";
    readonly splitKey: OrderedTerm;
    readonly rightShardId: ShardId;
  } | null {
    if (meta.status === "retired") {
      if (meta.retiredIntoShardId === null || meta.retiredIntoShardId === undefined) {
        throw new Error(`Retired shard ${this.shardId} is missing retiredIntoShardId`);
      }
      return {
        ok: false,
        code: "MOVED",
        splitKey: meta.lo,
        rightShardId: meta.retiredIntoShardId,
      };
    }
    if (meta.status === "merging") {
      // Never redirect >= hi back to R while merging (prevents L <-> R ping-pong; caller gets RETRY).
      return null;
    }
    if (meta.hi !== null && target.gte(meta.hi)) {
      if (meta.rightShardId === null) {
        throw new Error(`Shard ${this.shardId} has hi bound without rightSibling`);
      }
      return {
        ok: false,
        code: "MOVED",
        splitKey: meta.hi,
        rightShardId: meta.rightShardId,
      };
    }
    return null;
  }

  private movedIfPastHiDesc(
    endBound: Cursor | null,
    meta: ShardMeta,
  ): {
    readonly ok: false;
    readonly code: "MOVED";
    readonly splitKey: OrderedTerm;
    readonly rightShardId: ShardId;
  } | null {
    if (meta.status === "retired") {
      if (meta.retiredIntoShardId === null || meta.retiredIntoShardId === undefined) {
        throw new Error(`Retired shard ${this.shardId} is missing retiredIntoShardId`);
      }
      return {
        ok: false,
        code: "MOVED",
        splitKey: meta.lo,
        rightShardId: meta.retiredIntoShardId,
      };
    }
    if (meta.status === "merging") {
      return null;
    }
    if (meta.hi !== null && (endBound === null || endBound.gt(meta.hi))) {
      if (meta.rightShardId === null) {
        throw new Error(`Shard ${this.shardId} has hi bound without rightSibling`);
      }
      return {
        ok: false,
        code: "MOVED",
        splitKey: meta.hi,
        rightShardId: meta.rightShardId,
      };
    }
    return null;
  }

  private retryIfMergingPastHi(target: OrderedTerm | Cursor, meta: ShardMeta): boolean {
    return meta.status === "merging" && meta.hi !== null && target.gte(meta.hi);
  }

  private retryIfMergingPastHiDesc(endBound: Cursor | null, meta: ShardMeta): boolean {
    return (
      meta.status === "merging" && meta.hi !== null && (endBound === null || endBound.gt(meta.hi))
    );
  }

  // Unconditional upsert (`expected === undefined`) or CAS (`expected === null`
  // for insert-if-absent, `expected instanceof EncodedValue` for compare-and-swap).
  // Expired-but-unreaped rows are treated as logically absent for CAS and `previous`.
  put(
    key: OrderedTerm,
    value: EncodedValue,
    expected?: EncodedValue | null,
    options?: CorePutOptions,
  ): ShardPutResult {
    const keyBytes = key.toBytes();
    const valueBytes = value.toBytes();
    const now = this.effectiveNowMs(options?.nowMs);
    const expiresAtMs =
      options?.expiresAtMs !== undefined && options.expiresAtMs !== null
        ? options.expiresAtMs
        : null;
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const result = this.runMutatingTx((): ShardPutResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      this.hydrateHotMeta();
      if (meta.status === "retired") {
        const movedRetired = this.movedIfPastHi(key, meta);
        if (movedRetired !== null) return movedRetired;
      }
      this.assertKeyFitsColocation(key);
      if (key.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(key, meta);
      if (moved !== null) return moved;
      if (this.retryIfMergingPastHi(key, meta)) {
        return { ok: false, code: "RETRY" };
      }

      // Freeze [mid, hi) while splitting; keys < mid stay writable.
      if (meta.status === "splitting" && meta.split !== null && key.gte(meta.split.mid)) {
        return { ok: false, code: "RETRY" };
      }

      const existing = this.sql
        .exec("SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?", keyBytes)
        .toArray();
      const rawRow = existing[0];
      const rawPrevious = rawRow !== undefined ? toEncodedValue(rawRow["value"]) : null;
      const rawVersion =
        rawRow !== undefined ? LamportVersion.parse(toNumber(rawRow["version"])) : null;
      const rawExpiresAt = rawRow !== undefined ? toNullableNumber(rawRow["expires_at_ms"]) : null;
      const isLive = rawPrevious !== null && (rawExpiresAt === null || rawExpiresAt > now);
      const previous = isLive ? rawPrevious : null;
      const liveVersion = isLive && rawVersion !== null ? rawVersion : undefined;

      if (expected !== undefined) {
        const matches =
          expected === null
            ? previous === null
            : previous !== null &&
              matchesExpectedValue(previous, expected, options?.expectedSha256);
        if (!matches) {
          return {
            ok: true,
            swapped: false,
            value: previous,
            previous,
            ...(liveVersion !== undefined ? { version: liveVersion } : {}),
          };
        }
      }
      if (options?.expectedVersion !== undefined) {
        if (!isLive || liveVersion !== options.expectedVersion) {
          return {
            ok: true,
            swapped: false,
            value: previous,
            previous,
            ...(liveVersion !== undefined ? { version: liveVersion } : {}),
          };
        }
      }

      const newRowBytes = keyBytes.byteLength + valueBytes.byteLength;
      const oldRowBytes = rawPrevious !== null ? keyBytes.byteLength + rawPrevious.byteLength : 0;
      const deltaBytes = newRowBytes - oldRowBytes;
      const storedKvBytes = this.cachedKvBytes;

      // Enforce hard storage ceiling without touching keystone_kv when a write grows the shard.
      if (options?.maxBytes !== undefined && deltaBytes > 0) {
        const effectiveBytes = Math.max(storedKvBytes, options.currentBytes ?? storedKvBytes);
        if (effectiveBytes + deltaBytes > options.maxBytes) {
          return {
            ok: false,
            code: "OVERLOADED",
            reason: "SHARD_SIZE_LIMIT",
            retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
          };
        }
      }

      const nextKvBytes = Math.max(0, storedKvBytes + deltaBytes);
      const nextVersion = LamportVersion.next(this.cachedVersionClock);
      const outboxFlipped = options?.recordOutbox === true && !this.cachedOutboxEnabled;
      const shouldOutbox = options?.recordOutbox === true || this.cachedOutboxEnabled;
      if (
        shouldOutbox &&
        options?.maxOutboxRows !== undefined &&
        this.outboxCount() >= options.maxOutboxRows
      ) {
        return {
          ok: false,
          code: "OVERLOADED",
          reason: "OUTBOX_BACKPRESSURE",
          retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
        };
      }
      this.sql.exec(
        "INSERT OR REPLACE INTO keystone_kv (key, value, version, expires_at_ms) VALUES (?, ?, ?, ?)",
        keyBytes,
        valueBytes,
        nextVersion,
        expiresAtMs,
      );
      this.commitBlobInTx(value);
      this.retireBlobInTx(
        rawPrevious,
        now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
      );
      this.cachedKvBytes = nextKvBytes;
      this.cachedVersionClock = nextVersion;
      if (shouldOutbox) {
        this.cachedOutboxEnabled = true;
        this.sql.exec(
          "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'put', ?, ?)",
          keyBytes,
          nextVersion,
          valueBytes,
        );
      }
      const recordWatchLog = options?.recordWatchLog ?? true;
      const watchRequestedFlush = this.recordWatchEventInTx(
        nextVersion,
        keyBytes,
        "put",
        valueBytes,
        expiresAtMs,
        watchCap,
        recordWatchLog,
      );
      this.unflushedMetaWrites += 1;
      this.unflushedMetaBytes += Math.abs(deltaBytes);
      if (
        outboxFlipped ||
        watchRequestedFlush ||
        this.unflushedMetaWrites >= META_FLUSH_INTERVAL ||
        this.unflushedMetaBytes >= META_FLUSH_BYTE_DELTA
      ) {
        this.flushHotMetaInTx(watchRequestedFlush);
      } else {
        this.markKvBytesDirtyInTx();
      }
      return {
        ok: true,
        swapped: true,
        value,
        previous,
        version: nextVersion,
        ...(expiresAtMs !== null ? { expiresAtMs } : {}),
      };
    });

    if (result.ok && result.swapped) {
      if (expected === undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "put", {
          shardId: this.shardId,
          key: keyBytes,
          value: valueBytes,
        });
      } else {
        KEYSTONE_TRACE.emit("keystone-shard", "cas", {
          shardId: this.shardId,
          key: keyBytes,
          expected: expected !== null ? expected.toBytes() : null,
          value: valueBytes,
        });
      }
    }
    return result;
  }

  // Coalesced batch put: applies all items inside a single SQLite transaction so adjacent keys
  // share 4 KB B-tree leaf pages and commit in a single SRS replication quorum round-trip.
  batchPut(
    items: readonly CoreBatchPutItem[],
    options?: CoreBatchPutOptions,
  ): readonly ShardPutResult[] {
    if (items.length === 0) return [];
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const recordWatchLog = options?.recordWatchLog ?? true;
    const committedEvents: WatchLogEntry[] | null =
      options?.onCommittedEvent !== undefined ? [] : null;
    const results = this.runMutatingTx((): ShardPutResult[] => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return items.map(() => ({ ok: false, code: "RETRY" as const }));
      }
      this.hydrateHotMeta();

      const out: ShardPutResult[] = [];
      const blockedKeys = new Map<string, ShardPutResult>();
      let needsFlush = false;
      let anyWatchRequestedFlush = false;
      let runningEffectiveBytes =
        options?.maxBytes !== undefined
          ? Math.max(this.cachedKvBytes, options.currentBytes ?? this.cachedKvBytes)
          : this.cachedKvBytes;
      let cachedOutboxCnt: number | null = null;

      for (const item of items) {
        if (meta.status === "retired") {
          const movedRetired = this.movedIfPastHi(item.key, meta);
          if (movedRetired !== null) {
            out.push(movedRetired);
            continue;
          }
        }
        this.assertKeyFitsColocation(item.key);
        if (item.key.lt(meta.lo)) {
          throw new KeystoneKeyOutOfRangeError(this.shardId);
        }
        const moved = this.movedIfPastHi(item.key, meta);
        if (moved !== null) {
          out.push(moved);
          continue;
        }
        if (this.retryIfMergingPastHi(item.key, meta)) {
          out.push({ ok: false, code: "RETRY" });
          continue;
        }
        const keyHex = item.key.toHex();
        const priorBlock = blockedKeys.get(keyHex);
        if (priorBlock !== undefined) {
          out.push(priorBlock);
          continue;
        }
        if (meta.status === "splitting" && meta.split !== null && item.key.gte(meta.split.mid)) {
          const retryRes: ShardPutResult = { ok: false, code: "RETRY" };
          blockedKeys.set(keyHex, retryRes);
          out.push(retryRes);
          continue;
        }

        const keyBytes = item.key.toBytes();
        const valueBytes = item.value.toBytes();
        const expiresAtMs =
          item.expiresAtMs !== undefined && item.expiresAtMs !== null ? item.expiresAtMs : null;

        const existing = this.sql
          .exec(
            "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?",
            keyBytes,
          )
          .toArray();
        const rawRow = existing[0];
        const rawPrevious = rawRow !== undefined ? toEncodedValue(rawRow["value"]) : null;
        const rawVersion =
          rawRow !== undefined ? LamportVersion.parse(toNumber(rawRow["version"])) : null;
        const rawExpiresAt =
          rawRow !== undefined ? toNullableNumber(rawRow["expires_at_ms"]) : null;
        const isLive = rawPrevious !== null && (rawExpiresAt === null || rawExpiresAt > now);
        const previous = isLive ? rawPrevious : null;
        const liveVersion = isLive && rawVersion !== null ? rawVersion : undefined;

        if (item.expected !== undefined) {
          const matches =
            item.expected === null
              ? previous === null
              : previous !== null &&
                matchesExpectedValue(previous, item.expected, item.expectedSha256);
          if (!matches) {
            out.push({
              ok: true,
              swapped: false,
              value: previous,
              previous,
              ...(liveVersion !== undefined ? { version: liveVersion } : {}),
            });
            continue;
          }
        }
        if (item.expectedVersion !== undefined) {
          if (!isLive || liveVersion !== item.expectedVersion) {
            out.push({
              ok: true,
              swapped: false,
              value: previous,
              previous,
              ...(liveVersion !== undefined ? { version: liveVersion } : {}),
            });
            continue;
          }
        }

        const newRowBytes = keyBytes.byteLength + valueBytes.byteLength;
        const oldRowBytes = rawPrevious !== null ? keyBytes.byteLength + rawPrevious.byteLength : 0;
        const deltaBytes = newRowBytes - oldRowBytes;

        if (options?.maxBytes !== undefined && deltaBytes > 0) {
          if (runningEffectiveBytes + deltaBytes > options.maxBytes) {
            const overloadRes: ShardPutResult = {
              ok: false,
              code: "OVERLOADED",
              reason: "SHARD_SIZE_LIMIT",
              retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
            };
            blockedKeys.set(keyHex, overloadRes);
            out.push(overloadRes);
            continue;
          }
        }

        const outboxFlipped = item.recordOutbox === true && !this.cachedOutboxEnabled;
        const shouldOutbox = item.recordOutbox === true || this.cachedOutboxEnabled;
        if (shouldOutbox && options?.maxOutboxRows !== undefined) {
          if (cachedOutboxCnt === null) {
            cachedOutboxCnt = this.outboxCount();
          }
          if (cachedOutboxCnt >= options.maxOutboxRows) {
            const overloadRes: ShardPutResult = {
              ok: false,
              code: "OVERLOADED",
              reason: "OUTBOX_BACKPRESSURE",
              retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
            };
            blockedKeys.set(keyHex, overloadRes);
            out.push(overloadRes);
            continue;
          }
        }

        const nextVersion = LamportVersion.next(this.cachedVersionClock);
        this.sql.exec(
          "INSERT OR REPLACE INTO keystone_kv (key, value, version, expires_at_ms) VALUES (?, ?, ?, ?)",
          keyBytes,
          valueBytes,
          nextVersion,
          expiresAtMs,
        );
        this.commitBlobInTx(item.value);
        this.retireBlobInTx(
          rawPrevious,
          now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
        );
        this.cachedKvBytes = Math.max(0, this.cachedKvBytes + deltaBytes);
        runningEffectiveBytes = Math.max(0, runningEffectiveBytes + deltaBytes);
        this.cachedVersionClock = nextVersion;

        if (shouldOutbox) {
          this.cachedOutboxEnabled = true;
          this.sql.exec(
            "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'put', ?, ?)",
            keyBytes,
            nextVersion,
            valueBytes,
          );
          if (cachedOutboxCnt !== null) {
            cachedOutboxCnt += 1;
          }
        }
        const watchRequestedFlush = this.recordWatchEventInTx(
          nextVersion,
          keyBytes,
          "put",
          valueBytes,
          expiresAtMs,
          watchCap,
          recordWatchLog,
        );
        this.unflushedMetaWrites += 1;
        this.unflushedMetaBytes += Math.abs(deltaBytes);
        if (watchRequestedFlush) {
          anyWatchRequestedFlush = true;
        }
        if (outboxFlipped || watchRequestedFlush) {
          needsFlush = true;
        }
        if (committedEvents !== null) {
          committedEvents.push({
            version: nextVersion,
            key: item.key,
            op: "put",
            value: item.value,
            expiresAtMs,
          });
        }
        out.push({
          ok: true,
          swapped: true,
          value: item.value,
          previous,
          version: nextVersion,
          ...(expiresAtMs !== null ? { expiresAtMs } : {}),
        });
      }

      if (
        needsFlush ||
        this.unflushedMetaWrites >= META_FLUSH_INTERVAL ||
        this.unflushedMetaBytes >= META_FLUSH_BYTE_DELTA
      ) {
        this.flushHotMetaInTx(anyWatchRequestedFlush);
      } else if (this.unflushedMetaWrites > 0) {
        this.markKvBytesDirtyInTx();
      }
      return out;
    });

    if (committedEvents !== null && options?.onCommittedEvent !== undefined) {
      for (const ev of committedEvents) {
        options.onCommittedEvent(ev);
      }
    }

    for (let i = 0; i < items.length; i += 1) {
      const item = items[i];
      const res = results[i];
      if (item === undefined || res === undefined || !res.ok || !res.swapped) continue;
      if (item.expected === undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "put", {
          shardId: this.shardId,
          key: item.key.toBytes(),
          value: item.value.toBytes(),
        });
      } else {
        KEYSTONE_TRACE.emit("keystone-shard", "cas", {
          shardId: this.shardId,
          key: item.key.toBytes(),
          expected: item.expected !== null ? item.expected.toBytes() : null,
          value: item.value.toBytes(),
        });
      }
    }
    return results;
  }

  rm(key: OrderedTerm, expected?: EncodedValue, options?: CoreRmOptions): ShardRmResult {
    const keyBytes = key.toBytes();
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const result = this.runMutatingTx((): ShardRmResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      this.hydrateHotMeta();
      if (meta.status === "retired") {
        const movedRetired = this.movedIfPastHi(key, meta);
        if (movedRetired !== null) return movedRetired;
      }
      this.assertKeyFitsColocation(key);
      if (key.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(key, meta);
      if (moved !== null) return moved;
      if (this.retryIfMergingPastHi(key, meta)) {
        return { ok: false, code: "RETRY" };
      }

      // Freeze [mid, hi) while splitting; keys < mid stay writable.
      if (meta.status === "splitting" && meta.split !== null && key.gte(meta.split.mid)) {
        return { ok: false, code: "RETRY" };
      }

      const existing = this.sql
        .exec("SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?", keyBytes)
        .toArray();
      const rawRow = existing[0];
      if (rawRow === undefined) {
        return { ok: true, deleted: false, previous: null };
      }
      const rawExpiresAt = toNullableNumber(rawRow["expires_at_ms"]);
      if (rawExpiresAt !== null && rawExpiresAt <= now) {
        // Logically absent: CAS and unconditional rm both see an expired row as missing.
        return { ok: true, deleted: false, previous: null };
      }
      const previous = toEncodedValue(rawRow["value"]);
      const liveVersion = LamportVersion.parse(toNumber(rawRow["version"]));
      if (
        expected !== undefined &&
        !matchesExpectedValue(previous, expected, options?.expectedSha256)
      ) {
        return { ok: true, deleted: false, previous, version: liveVersion };
      }
      if (options?.expectedVersion !== undefined && liveVersion !== options.expectedVersion) {
        return { ok: true, deleted: false, previous, version: liveVersion };
      }
      const removedBytes = keyBytes.byteLength + previous.byteLength;
      const nextKvBytes = Math.max(0, this.cachedKvBytes - removedBytes);
      const nextVersion = LamportVersion.next(this.cachedVersionClock);
      const outboxFlipped = options?.recordOutbox === true && !this.cachedOutboxEnabled;
      const shouldOutbox = options?.recordOutbox === true || this.cachedOutboxEnabled;
      if (
        shouldOutbox &&
        options?.maxOutboxRows !== undefined &&
        this.outboxCount() >= options.maxOutboxRows
      ) {
        return {
          ok: false,
          code: "OVERLOADED",
          reason: "OUTBOX_BACKPRESSURE",
          retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
        };
      }
      this.sql.exec("DELETE FROM keystone_kv WHERE key = ?", keyBytes);
      this.retireBlobInTx(
        previous,
        now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
      );
      this.cachedKvBytes = nextKvBytes;
      this.cachedVersionClock = nextVersion;
      if (shouldOutbox) {
        this.cachedOutboxEnabled = true;
        this.sql.exec(
          "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'rm', ?, NULL)",
          keyBytes,
          nextVersion,
        );
      }
      const recordWatchLog = options?.recordWatchLog ?? true;
      const watchRequestedFlush = this.recordWatchEventInTx(
        nextVersion,
        keyBytes,
        "rm",
        null,
        null,
        watchCap,
        recordWatchLog,
      );
      this.unflushedMetaWrites += 1;
      this.unflushedMetaBytes += removedBytes;
      // Preserve ABA-safe Lamport monotonicity across DO eviction: deleting a row removes its
      // version from keystone_kv, so flush version_clock unless watch_log or outbox persisted it.
      const versionPersistedElsewhere = recordWatchLog || shouldOutbox;
      const needsClockFlush =
        !versionPersistedElsewhere && this.cachedVersionClock > this.persistedVersionClock;
      if (
        outboxFlipped ||
        watchRequestedFlush ||
        needsClockFlush ||
        this.unflushedMetaWrites >= META_FLUSH_INTERVAL ||
        this.unflushedMetaBytes >= META_FLUSH_BYTE_DELTA
      ) {
        this.flushHotMetaInTx(watchRequestedFlush);
      } else {
        this.markKvBytesDirtyInTx();
      }
      return {
        ok: true,
        deleted: true,
        previous,
        version: nextVersion,
      };
    });

    if (result.ok && result.deleted) {
      if (expected === undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "rm", {
          shardId: this.shardId,
          key: keyBytes,
        });
      } else {
        KEYSTONE_TRACE.emit("keystone-shard", "rm_cas", {
          shardId: this.shardId,
          key: keyBytes,
          expected: expected.toBytes(),
        });
      }
    }
    return result;
  }

  // Coalesced batch point read: deduplicates repeated keys inside one shard RPC with 0 SQLite writes.
  batchGet(keys: readonly OrderedTerm[], nowMs?: number): readonly ShardGetResult[] {
    if (keys.length === 0) return [];
    const meta = this.meta();
    if (meta.status === "unused") {
      throw new KeystoneUninitializedShardError(this.shardId, "batchGet");
    }
    const now = this.effectiveNowMs(nowMs);
    const seen = new Map<string, ShardGetResult>();
    const out: ShardGetResult[] = [];
    for (const key of keys) {
      if (meta.status === "retired") {
        const movedRetired = this.movedIfPastHi(key, meta);
        if (movedRetired !== null) {
          out.push(movedRetired);
          continue;
        }
      }
      if (key.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(key, meta);
      if (moved !== null) {
        out.push(moved);
        continue;
      }
      if (this.retryIfMergingPastHi(key, meta)) {
        out.push({ ok: false, code: "RETRY" });
        continue;
      }
      const hex = key.toHex();
      const cached = seen.get(hex);
      if (cached !== undefined) {
        out.push(cached);
        continue;
      }
      const rows = this.sql
        .exec(
          "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?",
          key.toBytes(),
        )
        .toArray();
      const row = rows[0];
      let res: ShardGetResult;
      if (row === undefined) {
        res = { ok: true, found: false };
      } else {
        const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
        if (expiresAtMs !== null && expiresAtMs <= now) {
          res = { ok: true, found: false };
        } else {
          res = {
            ok: true,
            found: true,
            value: toEncodedValue(row["value"]),
            version: LamportVersion.parse(toNumber(row["version"])),
            ...(expiresAtMs !== null ? { expiresAtMs } : {}),
          };
        }
      }
      seen.set(hex, res);
      out.push(res);
    }
    return out;
  }

  // Coalesced batch delete: executes all deletes in a single SQLite transaction, preserving
  // duplicate-key order, CAS predicates, split freeze, outbox backpressure, and ABA-safe versions.
  batchRm(
    items: readonly CoreBatchRmItem[],
    options?: CoreBatchRmOptions,
  ): readonly ShardRmResult[] {
    if (items.length === 0) return [];
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const recordWatchLog = options?.recordWatchLog ?? true;
    const committedEvents: WatchLogEntry[] | null =
      options?.onCommittedEvent !== undefined ? [] : null;

    const results = this.runMutatingTx((): ShardRmResult[] => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return items.map(() => ({ ok: false, code: "RETRY" as const }));
      }
      this.hydrateHotMeta();

      const out: ShardRmResult[] = [];
      const blockedKeys = new Map<string, ShardRmResult>();
      let needsFlush = false;
      let anyWatchRequestedFlush = false;
      let anyDeletedUnlogged = false;
      let cachedOutboxCnt: number | null = null;

      for (const item of items) {
        if (meta.status === "retired") {
          const movedRetired = this.movedIfPastHi(item.key, meta);
          if (movedRetired !== null) {
            out.push(movedRetired);
            continue;
          }
        }
        if (item.key.lt(meta.lo)) {
          throw new KeystoneKeyOutOfRangeError(this.shardId);
        }
        const moved = this.movedIfPastHi(item.key, meta);
        if (moved !== null) {
          out.push(moved);
          continue;
        }
        if (this.retryIfMergingPastHi(item.key, meta)) {
          out.push({ ok: false, code: "RETRY" });
          continue;
        }
        const keyHex = item.key.toHex();
        const priorBlock = blockedKeys.get(keyHex);
        if (priorBlock !== undefined) {
          out.push(priorBlock);
          continue;
        }
        if (meta.status === "splitting" && meta.split !== null && item.key.gte(meta.split.mid)) {
          const retryRes: ShardRmResult = { ok: false, code: "RETRY" };
          blockedKeys.set(keyHex, retryRes);
          out.push(retryRes);
          continue;
        }

        const keyBytes = item.key.toBytes();
        const existing = this.sql
          .exec(
            "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?",
            keyBytes,
          )
          .toArray();
        const rawRow = existing[0];
        if (rawRow === undefined) {
          out.push({ ok: true, deleted: false, previous: null });
          continue;
        }
        const rawExpiresAt = toNullableNumber(rawRow["expires_at_ms"]);
        if (rawExpiresAt !== null && rawExpiresAt <= now) {
          out.push({ ok: true, deleted: false, previous: null });
          continue;
        }
        const previous = toEncodedValue(rawRow["value"]);
        const liveVersion = LamportVersion.parse(toNumber(rawRow["version"]));
        if (
          item.expected !== undefined &&
          !matchesExpectedValue(previous, item.expected, item.expectedSha256)
        ) {
          out.push({ ok: true, deleted: false, previous, version: liveVersion });
          continue;
        }
        if (item.expectedVersion !== undefined && liveVersion !== item.expectedVersion) {
          out.push({ ok: true, deleted: false, previous, version: liveVersion });
          continue;
        }

        const outboxFlipped = item.recordOutbox === true && !this.cachedOutboxEnabled;
        const shouldOutbox = item.recordOutbox === true || this.cachedOutboxEnabled;
        if (shouldOutbox && options?.maxOutboxRows !== undefined) {
          if (cachedOutboxCnt === null) {
            cachedOutboxCnt = this.outboxCount();
          }
          if (cachedOutboxCnt >= options.maxOutboxRows) {
            const overloadRes: ShardRmResult = {
              ok: false,
              code: "OVERLOADED",
              reason: "OUTBOX_BACKPRESSURE",
              retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
            };
            blockedKeys.set(keyHex, overloadRes);
            out.push(overloadRes);
            continue;
          }
        }

        const removedBytes = keyBytes.byteLength + previous.byteLength;
        const nextVersion = LamportVersion.next(this.cachedVersionClock);
        this.sql.exec("DELETE FROM keystone_kv WHERE key = ?", keyBytes);
        this.retireBlobInTx(
          previous,
          now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
        );
        this.cachedKvBytes = Math.max(0, this.cachedKvBytes - removedBytes);
        this.cachedVersionClock = nextVersion;

        if (shouldOutbox) {
          this.cachedOutboxEnabled = true;
          this.sql.exec(
            "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'rm', ?, NULL)",
            keyBytes,
            nextVersion,
          );
          if (cachedOutboxCnt !== null) cachedOutboxCnt += 1;
        }
        const watchRequestedFlush = this.recordWatchEventInTx(
          nextVersion,
          keyBytes,
          "rm",
          null,
          null,
          watchCap,
          recordWatchLog,
        );
        if (committedEvents !== null) {
          committedEvents.push({
            version: nextVersion,
            key: item.key,
            op: "rm",
            value: null,
            expiresAtMs: null,
          });
        }
        if (!recordWatchLog && !shouldOutbox) {
          anyDeletedUnlogged = true;
        }
        this.unflushedMetaWrites += 1;
        this.unflushedMetaBytes += removedBytes;
        if (outboxFlipped || watchRequestedFlush) {
          needsFlush = true;
          if (watchRequestedFlush) anyWatchRequestedFlush = true;
        }
        out.push({
          ok: true,
          deleted: true,
          previous,
          version: nextVersion,
        });
      }

      const needsClockFlush =
        anyDeletedUnlogged && this.cachedVersionClock > this.persistedVersionClock;
      if (
        needsFlush ||
        needsClockFlush ||
        this.unflushedMetaWrites >= META_FLUSH_INTERVAL ||
        this.unflushedMetaBytes >= META_FLUSH_BYTE_DELTA
      ) {
        this.flushHotMetaInTx(anyWatchRequestedFlush);
      } else if (this.unflushedMetaWrites > 0) {
        this.markKvBytesDirtyInTx();
      }
      return out;
    });

    if (committedEvents !== null && options?.onCommittedEvent !== undefined) {
      for (const ev of committedEvents) {
        options.onCommittedEvent(ev);
      }
    }
    return results;
  }

  // Bounded bulk range delete: deletes up to `limit` physical rows in [startBound, endBound)
  // within one SQLite transaction, preserving exact kvBytes, ABA-safe versionClock, outbox,
  // watch log, and B-link sibling chaining.
  rmRange(
    startBound: Cursor,
    endBound: Cursor | null,
    limit: number,
    options?: CoreRmRangeOptions,
  ): ShardRmRangeResult {
    if (!Number.isSafeInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const recordWatchLog = options?.recordWatchLog ?? true;
    const committedEvents: WatchLogEntry[] | null =
      options?.onCommittedEvent !== undefined ? [] : null;

    const result = this.runMutatingTx((): ShardRmRangeResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      if (meta.status === "retired") {
        const movedRetired = this.movedIfPastHi(startBound, meta);
        if (movedRetired !== null) return movedRetired;
      }
      if (startBound.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const movedRange = this.movedIfPastHi(startBound, meta);
      if (movedRange !== null) return movedRange;
      if (this.retryIfMergingPastHi(startBound, meta)) {
        return { ok: false, code: "RETRY" };
      }
      if (endBound !== null && startBound.gte(endBound)) {
        return {
          ok: true,
          deleted: 0,
          nextCursor: null,
          nextShardId: null,
          shardHi: meta.hi,
        };
      }

      let effectiveEnd: Cursor | null = endBound;
      if (meta.hi !== null) {
        const hiCursor = meta.hi.toCursor();
        if (effectiveEnd === null || hiCursor.lt(effectiveEnd)) {
          effectiveEnd = hiCursor;
        }
      }

      // Freeze [mid, hi) while splitting so range delete never mutates keys being copied to R.
      if (
        meta.status === "splitting" &&
        meta.split !== null &&
        (effectiveEnd === null || effectiveEnd.gt(meta.split.mid))
      ) {
        return { ok: false, code: "RETRY" };
      }

      this.hydrateHotMeta();
      const outboxFlipped = options?.recordOutbox === true && !this.cachedOutboxEnabled;
      const shouldOutbox = options?.recordOutbox === true || this.cachedOutboxEnabled;

      let effectiveLimit = limit;
      if (shouldOutbox && options?.maxOutboxRows !== undefined) {
        const remaining = options.maxOutboxRows - this.outboxCount();
        if (remaining <= 0) {
          return {
            ok: false,
            code: "OVERLOADED",
            reason: "OUTBOX_BACKPRESSURE",
            retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
          };
        }
        effectiveLimit = Math.min(effectiveLimit, remaining);
      }

      const rows =
        effectiveEnd !== null
          ? this.sql
              .exec(
                `SELECT key, length(key) + length(value) AS row_bytes, expires_at_ms,
                        CASE WHEN substr(value, 1, 1) = X'00' THEN value ELSE NULL END AS blob_ref
                 FROM keystone_kv
                 WHERE key >= ? AND key < ?
                 ORDER BY key ASC
                 LIMIT ?`,
                startBound.toBytes(),
                effectiveEnd.toBytes(),
                effectiveLimit,
              )
              .toArray()
          : this.sql
              .exec(
                `SELECT key, length(key) + length(value) AS row_bytes, expires_at_ms,
                        CASE WHEN substr(value, 1, 1) = X'00' THEN value ELSE NULL END AS blob_ref
                 FROM keystone_kv
                 WHERE key >= ?
                 ORDER BY key ASC
                 LIMIT ?`,
                startBound.toBytes(),
                effectiveLimit,
              )
              .toArray();

      if (rows.length === 0) {
        const reachedEndBound = meta.hi === null || (endBound !== null && meta.hi.gte(endBound));
        if (reachedEndBound) {
          return {
            ok: true,
            deleted: 0,
            nextCursor: null,
            nextShardId: null,
            shardHi: meta.hi,
          };
        }
        return {
          ok: true,
          deleted: 0,
          nextCursor: meta.hi.toCursor(),
          nextShardId: meta.rightShardId,
          shardHi: meta.hi,
        };
      }

      const firstKeyBytes = toBytes(rows[0]!["key"]);
      const lastRow = rows[rows.length - 1]!;
      const lastKeyBytes = toBytes(lastRow["key"]);
      const lastKeyTerm = OrderedTerm.parse(lastKeyBytes);

      // Single B-tree range DELETE for the selected batch!
      this.sql.exec(
        "DELETE FROM keystone_kv WHERE key >= ? AND key <= ?",
        firstKeyBytes,
        lastKeyBytes,
      );

      let removedBytes = 0;
      let liveDeleted = 0;
      let watchRequestedFlush = false;
      const retireAt = now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS);

      for (const row of rows) {
        const keyBytes = toBytes(row["key"]);
        const rowBytes = toNumber(row["row_bytes"]);
        const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
        const blobRefRaw = row["blob_ref"];
        if (blobRefRaw !== null && blobRefRaw !== undefined) {
          this.retireBlobBytesInTx(toBytes(blobRefRaw), retireAt);
        }
        const isExpired = expiresAtMs !== null && expiresAtMs <= now;
        removedBytes += rowBytes;
        if (!isExpired) {
          liveDeleted += 1;
        }
        if (!isExpired || shouldOutbox || recordWatchLog || committedEvents !== null) {
          const nextVersion = LamportVersion.next(this.cachedVersionClock);
          this.cachedVersionClock = nextVersion;
          const op: WatchOp = isExpired ? "expire" : "rm";
          if (shouldOutbox) {
            this.cachedOutboxEnabled = true;
            this.sql.exec(
              "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, ?, ?, NULL)",
              keyBytes,
              op,
              nextVersion,
            );
          }
          if (
            this.recordWatchEventInTx(
              nextVersion,
              keyBytes,
              op,
              null,
              null,
              watchCap,
              recordWatchLog,
            )
          ) {
            watchRequestedFlush = true;
          }
          if (committedEvents !== null) {
            committedEvents.push({
              version: nextVersion,
              key: OrderedTerm.parse(keyBytes),
              op,
              value: null,
              expiresAtMs: null,
            });
          }
        }
      }

      this.cachedKvBytes = Math.max(0, this.cachedKvBytes - removedBytes);
      // Bulk deletes always flush kv_bytes + version_clock for exact size tracking & ABA safety.
      this.flushHotMetaInTx(watchRequestedFlush || outboxFlipped);

      if (rows.length === effectiveLimit) {
        return {
          ok: true,
          deleted: liveDeleted,
          nextCursor: lastKeyTerm.strictlyAfter(),
          nextShardId: null,
          shardHi: meta.hi,
        };
      }

      const reachedEndBound = meta.hi === null || (endBound !== null && meta.hi.gte(endBound));
      if (reachedEndBound) {
        return {
          ok: true,
          deleted: liveDeleted,
          nextCursor: null,
          nextShardId: null,
          shardHi: meta.hi,
        };
      }

      return {
        ok: true,
        deleted: liveDeleted,
        nextCursor: meta.hi.toCursor(),
        nextShardId: meta.rightShardId,
        shardHi: meta.hi,
      };
    });

    if (committedEvents !== null && options?.onCommittedEvent !== undefined) {
      for (const ev of committedEvents) {
        options.onCommittedEvent(ev);
      }
    }
    return result;
  }

  // Wipe all user rows, outbox, and watch log on this shard while keeping monotonic version_clock
  // and bumping split_epoch so stale background split jobs cannot resurrect dropped data.
  dropShard(nowMs?: number): ShardDropResult {
    const now = this.effectiveNowMs(nowMs);
    return this.runMutatingTx((): ShardDropResult => {
      const meta = this.meta();
      if (meta.status === "splitting" || meta.status === "merging") {
        return { ok: false, code: "RETRY" };
      }
      if (meta.status === "retired") {
        return { ok: true, deletedRows: 0, rightShardId: null };
      }
      this.hydrateHotMeta();
      const countRow = this.sql
        .exec(
          "SELECT COUNT(*) AS cnt FROM keystone_kv WHERE expires_at_ms IS NULL OR expires_at_ms > ?",
          now,
        )
        .one();
      const deletedRows = toNumber(countRow["cnt"]);
      const rightShardId = meta.rightShardId;

      // Retire all offloaded R2 blobs on this shard into keystone_blob_gc so gcBlobs cleans them up.
      const blobRows = this.sql
        .exec("SELECT value FROM keystone_kv WHERE substr(value, 1, 1) = X'00'")
        .toArray();
      for (const row of blobRows) {
        this.retireBlobBytesInTx(toBytes(row["value"]), now);
      }

      this.sql.exec("DELETE FROM keystone_kv");
      this.sql.exec("DELETE FROM keystone_outbox");
      this.sql.exec("DELETE FROM keystone_watch_log");

      this.cachedKvBytes = 0;
      this.cachedOutboxEnabled = false;
      this.cachedWatchCompactedThrough = this.cachedVersionClock;
      this.cachedWatchLogCount = 0;
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'unused',
             lo = ?,
             hi = NULL,
             right_shard_id = NULL,
             split_mid = NULL,
             split_right_id = NULL,
             split_epoch = split_epoch + 1,
             kv_bytes = 0,
             kv_bytes_dirty = 0,
             version_clock = ?,
             outbox_enabled = 0,
             watch_compacted_through = ?,
             colocation_depth = NULL
         WHERE id = 1`,
        OrderedTerm.EMPTY.toBytes(),
        this.cachedVersionClock,
        this.cachedVersionClock,
      );
      this.persistedVersionClock = this.cachedVersionClock;
      this.unflushedMetaWrites = 0;
      this.unflushedMetaBytes = 0;
      this.kvBytesDirtyPersisted = false;
      this.cachedColocationDepth = null;
      return { ok: true, deletedRows, rightShardId };
    });
  }

  get(key: OrderedTerm, nowMs?: number): ShardGetResult {
    const meta = this.meta();
    if (meta.status === "unused") {
      throw new KeystoneUninitializedShardError(this.shardId, "get");
    }
    if (meta.status === "retired") {
      const movedRetired = this.movedIfPastHi(key, meta);
      if (movedRetired !== null) return movedRetired;
    }
    if (key.lt(meta.lo)) {
      throw new KeystoneKeyOutOfRangeError(this.shardId);
    }
    const moved = this.movedIfPastHi(key, meta);
    if (moved !== null) return moved;
    if (this.retryIfMergingPastHi(key, meta)) {
      return { ok: false, code: "RETRY" };
    }

    const now = this.effectiveNowMs(nowMs);
    const rows = this.sql
      .exec(
        "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key = ?",
        key.toBytes(),
      )
      .toArray();
    const row = rows[0];
    if (row === undefined) {
      return { ok: true, found: false };
    }
    const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
    if (expiresAtMs !== null && expiresAtMs <= now) {
      return { ok: true, found: false };
    }
    return {
      ok: true,
      found: true,
      value: toEncodedValue(row["value"]),
      version: LamportVersion.parse(toNumber(row["version"])),
      ...(expiresAtMs !== null ? { expiresAtMs } : {}),
    };
  }

  // O(1) single-shard atomic multi-key CAS transaction within one colocation group.
  // Evaluates ALL point-key preconditions against live (non-expired) state before mutating
  // anything, then applies all puts/rms inside one SQLite transaction (1 SRS quorum ack).
  tx(
    group: OrderedTerm,
    checks: readonly CoreTxCheck[],
    ops: readonly CoreTxOp[],
    options?: CoreTxOptions,
  ): ShardTxResult {
    const maxChecks = options?.maxChecks ?? DEFAULT_MAX_TX_CHECKS;
    const maxOps = options?.maxOps ?? DEFAULT_MAX_TX_OPS;
    if (checks.length > maxChecks) {
      throw new KeystoneColocationError(
        `tx() exceeded max checks (${checks.length} > ${maxChecks})`,
      );
    }
    if (ops.length > maxOps) {
      throw new KeystoneColocationError(`tx() exceeded max ops (${ops.length} > ${maxOps})`);
    }
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const recordWatchLog = options?.recordWatchLog ?? true;
    const committedEvents: WatchLogEntry[] | null =
      options?.onCommittedEvent !== undefined ? [] : null;

    const result = this.runMutatingTx((): ShardTxResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      this.hydrateHotMeta();
      const depth = this.cachedColocationDepth;
      if (depth === null) {
        throw new KeystoneColocationError(
          "tx() requires a table configured with colocationDepth >= 1",
        );
      }
      const groupCanonical = group.prefixOfDepth(depth);
      if (groupCanonical === null || !groupCanonical.equals(group)) {
        throw new KeystoneColocationError(
          `tx() group must have exact tuple length ${depth} (colocationDepth=${depth})`,
        );
      }
      for (const check of checks) {
        const keyGroup = check.key.prefixOfDepth(depth);
        if (keyGroup === null || !keyGroup.equals(group)) {
          throw new KeystoneColocationError(
            `tx() check key must belong to colocation group of depth ${depth}`,
          );
        }
      }
      for (const op of ops) {
        const keyGroup = op.key.prefixOfDepth(depth);
        if (keyGroup === null || !keyGroup.equals(group)) {
          throw new KeystoneColocationError(
            `tx() op key must belong to colocation group of depth ${depth}`,
          );
        }
      }

      if (meta.status === "retired") {
        const movedRetired = this.movedIfPastHi(group, meta);
        if (movedRetired !== null) return movedRetired;
      }
      if (group.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(group, meta);
      if (moved !== null) return moved;
      if (this.retryIfMergingPastHi(group, meta)) {
        return { ok: false, code: "RETRY" };
      }

      // Because split.mid is group-aligned, the entire group is either unfrozen (< mid)
      // or frozen (>= mid) together.
      if (meta.status === "splitting" && meta.split !== null && group.gte(meta.split.mid)) {
        return { ok: false, code: "RETRY" };
      }

      // Shared per-transaction row cache so every distinct key is SELECTed from keystone_kv
      // at most ONCE across Phase 1 (checks), Phase 2 (overload pre-check), and Phase 3 (apply).
      interface TxRowState {
        rawValue: EncodedValue | null;
        version: LamportVersion | null;
        expiresAtMs: number | null;
        isLive: boolean;
      }
      const rowCache = new Map<string, TxRowState>();
      const readTxRow = (key: OrderedTerm): TxRowState => {
        const keyHex = key.toHex();
        const cached = rowCache.get(keyHex);
        if (cached !== undefined) return cached;
        const rawRow = this.sql
          .exec(
            "SELECT value, version, expires_at_ms FROM keystone_kv WHERE key = ?",
            key.toBytes(),
          )
          .toArray()[0];
        const rawValue = rawRow !== undefined ? toEncodedValue(rawRow["value"]) : null;
        const version =
          rawRow !== undefined ? LamportVersion.parse(toNumber(rawRow["version"])) : null;
        const expiresAtMs = rawRow !== undefined ? toNullableNumber(rawRow["expires_at_ms"]) : null;
        const isLive = rawValue !== null && (expiresAtMs === null || expiresAtMs > now);
        const state: TxRowState = { rawValue, version, expiresAtMs, isLive };
        rowCache.set(keyHex, state);
        return state;
      };

      // Phase 1: Evaluate all preconditions against live (non-expired) state before ANY write.
      for (let i = 0; i < checks.length; i += 1) {
        const check = checks[i];
        if (check === undefined) continue;
        const row = readTxRow(check.key);

        let passed = false;
        switch (check.kind) {
          case "ifAbsent":
            passed = !row.isLive;
            break;
          case "ifExists":
            passed = row.isLive;
            break;
          case "expected":
            passed =
              row.isLive &&
              row.rawValue !== null &&
              matchesExpectedValue(row.rawValue, check.expected, check.expectedSha256);
            break;
          case "expectedVersion":
            passed = row.isLive && row.version === check.expectedVersion;
            break;
        }
        if (!passed) {
          return {
            ok: true,
            committed: false,
            conflict: {
              checkIndex: i,
              key: check.key,
              found: row.isLive,
              value: row.isLive ? row.rawValue : null,
              ...(row.isLive && row.version !== null ? { version: row.version } : {}),
              ...(row.isLive && row.expiresAtMs !== null ? { expiresAtMs: row.expiresAtMs } : {}),
            },
          };
        }
      }

      if (ops.length === 0) {
        return {
          ok: true,
          committed: true,
          version: this.cachedVersionClock,
          versions: [],
        };
      }

      // Phase 2: Pre-check maxBytes & maxOutboxRows BEFORE any mutation (all-or-nothing overload).
      const existingOutboxEnabled = this.cachedOutboxEnabled;
      const anyOutboxRequested = ops.some((op) => op.recordOutbox === true);
      const outboxFlipped = anyOutboxRequested && !existingOutboxEnabled;
      const shouldOutbox = anyOutboxRequested || existingOutboxEnabled;

      const simulatedState = new Map<string, { bytes: number; isLive: boolean }>();
      let netDeltaBytes = 0;
      let estimatedOutboxWrites = 0;

      for (const op of ops) {
        const keyHex = op.key.toHex();
        let sim = simulatedState.get(keyHex);
        if (sim === undefined) {
          const row = readTxRow(op.key);
          sim = {
            bytes: row.rawValue !== null ? op.key.byteLength + row.rawValue.byteLength : 0,
            isLive: row.isLive,
          };
          simulatedState.set(keyHex, sim);
        }
        if (op.op === "put") {
          const nextBytes = op.key.byteLength + op.value.byteLength;
          netDeltaBytes += nextBytes - sim.bytes;
          const opExpiresAt =
            op.expiresAtMs !== undefined && op.expiresAtMs !== null ? op.expiresAtMs : null;
          sim.bytes = nextBytes;
          sim.isLive = opExpiresAt === null || opExpiresAt > now;
          if (shouldOutbox) {
            estimatedOutboxWrites += 1;
          }
        } else {
          netDeltaBytes -= sim.bytes;
          if (sim.isLive && shouldOutbox) {
            estimatedOutboxWrites += 1;
          }
          sim.bytes = 0;
          sim.isLive = false;
        }
      }

      if (options?.maxBytes !== undefined && netDeltaBytes > 0) {
        const effectiveBytes = Math.max(
          this.cachedKvBytes,
          options.currentBytes ?? this.cachedKvBytes,
        );
        if (effectiveBytes + netDeltaBytes > options.maxBytes) {
          return {
            ok: false,
            code: "OVERLOADED",
            reason: "SHARD_SIZE_LIMIT",
            retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
          };
        }
      }

      if (
        shouldOutbox &&
        options?.maxOutboxRows !== undefined &&
        estimatedOutboxWrites > 0 &&
        this.outboxCount() + estimatedOutboxWrites > options.maxOutboxRows
      ) {
        return {
          ok: false,
          code: "OVERLOADED",
          reason: "OUTBOX_BACKPRESSURE",
          retryAfterMs: options.retryAfterMs ?? DEFAULT_SIZE_RETRY_AFTER_MS,
        };
      }

      // Phase 3: Apply all mutations atomically inside this single SQLite transaction.
      // Every op key is already populated in rowCache (0 additional SELECTs).
      const versions: LamportVersion[] = [];
      let anyWatchRequestedFlush = false;
      let anyMutated = false;
      let anyDeleted = false;
      let maxLoggedVersionInTx = this.persistedVersionClock;

      for (const op of ops) {
        const keyHex = op.key.toHex();
        const keyBytes = op.key.toBytes();
        const current = readTxRow(op.key);
        const rawPrevious = current.rawValue;
        const isLive = current.isLive;

        if (op.op === "put") {
          const valueBytes = op.value.toBytes();
          const expiresAtMs =
            op.expiresAtMs !== undefined && op.expiresAtMs !== null ? op.expiresAtMs : null;
          const oldRowBytes =
            rawPrevious !== null ? keyBytes.byteLength + rawPrevious.byteLength : 0;
          const newRowBytes = keyBytes.byteLength + valueBytes.byteLength;
          const deltaBytes = newRowBytes - oldRowBytes;

          const nextVersion = LamportVersion.next(this.cachedVersionClock);
          this.sql.exec(
            "INSERT OR REPLACE INTO keystone_kv (key, value, version, expires_at_ms) VALUES (?, ?, ?, ?)",
            keyBytes,
            valueBytes,
            nextVersion,
            expiresAtMs,
          );
          this.commitBlobInTx(op.value);
          this.retireBlobInTx(
            rawPrevious,
            now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
          );
          this.cachedKvBytes = Math.max(0, this.cachedKvBytes + deltaBytes);
          this.cachedVersionClock = nextVersion;
          if (shouldOutbox) {
            this.cachedOutboxEnabled = true;
            this.sql.exec(
              "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'put', ?, ?)",
              keyBytes,
              nextVersion,
              valueBytes,
            );
          }
          const watchRequestedFlush = this.recordWatchEventInTx(
            nextVersion,
            keyBytes,
            "put",
            valueBytes,
            expiresAtMs,
            watchCap,
            recordWatchLog,
          );
          if (watchRequestedFlush) anyWatchRequestedFlush = true;
          if ((recordWatchLog || shouldOutbox) && nextVersion > maxLoggedVersionInTx) {
            maxLoggedVersionInTx = nextVersion;
          }
          this.unflushedMetaWrites += 1;
          this.unflushedMetaBytes += Math.abs(deltaBytes);
          anyMutated = true;
          versions.push(nextVersion);
          rowCache.set(keyHex, {
            rawValue: op.value,
            version: nextVersion,
            expiresAtMs,
            isLive: expiresAtMs === null || expiresAtMs > now,
          });
          if (committedEvents !== null) {
            committedEvents.push({
              version: nextVersion,
              key: op.key,
              op: "put",
              value: op.value,
              expiresAtMs,
            });
          }
        } else {
          if (rawPrevious === null) {
            versions.push(LamportVersion.ZERO);
            continue;
          }
          const removedBytes = keyBytes.byteLength + rawPrevious.byteLength;
          this.sql.exec("DELETE FROM keystone_kv WHERE key = ?", keyBytes);
          this.retireBlobInTx(
            rawPrevious,
            now + (options?.blobRetireGraceMs ?? DEFAULT_BLOB_RETIRE_GRACE_MS),
          );
          this.cachedKvBytes = Math.max(0, this.cachedKvBytes - removedBytes);
          anyDeleted = true;
          rowCache.set(keyHex, {
            rawValue: null,
            version: null,
            expiresAtMs: null,
            isLive: false,
          });
          if (!isLive) {
            // Physically cleaned up an already-expired row; logically absent so no event emitted.
            this.unflushedMetaWrites += 1;
            this.unflushedMetaBytes += removedBytes;
            anyMutated = true;
            versions.push(LamportVersion.ZERO);
            continue;
          }
          const nextVersion = LamportVersion.next(this.cachedVersionClock);
          this.cachedVersionClock = nextVersion;
          if (shouldOutbox) {
            this.cachedOutboxEnabled = true;
            this.sql.exec(
              "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'rm', ?, NULL)",
              keyBytes,
              nextVersion,
            );
          }
          const watchRequestedFlush = this.recordWatchEventInTx(
            nextVersion,
            keyBytes,
            "rm",
            null,
            null,
            watchCap,
            recordWatchLog,
          );
          if (watchRequestedFlush) anyWatchRequestedFlush = true;
          if ((recordWatchLog || shouldOutbox) && nextVersion > maxLoggedVersionInTx) {
            maxLoggedVersionInTx = nextVersion;
          }
          this.unflushedMetaWrites += 1;
          this.unflushedMetaBytes += removedBytes;
          anyMutated = true;
          versions.push(nextVersion);
          if (committedEvents !== null) {
            committedEvents.push({
              version: nextVersion,
              key: op.key,
              op: "rm",
              value: null,
              expiresAtMs: null,
            });
          }
        }
      }

      // Preserve ABA-safe Lamport monotonicity across DO eviction whenever a deletion could
      // drop the highest durable version below cachedVersionClock (including put-expired + rm
      // of the same key within a single tx).
      let maxDurableVersionInTx = maxLoggedVersionInTx;
      if (anyDeleted && maxDurableVersionInTx < this.cachedVersionClock) {
        for (const state of rowCache.values()) {
          if (
            state.rawValue !== null &&
            state.version !== null &&
            state.version > maxDurableVersionInTx
          ) {
            maxDurableVersionInTx = state.version;
          }
        }
      }
      const needsClockFlush = anyDeleted && maxDurableVersionInTx < this.cachedVersionClock;
      if (
        outboxFlipped ||
        anyWatchRequestedFlush ||
        needsClockFlush ||
        this.unflushedMetaWrites >= META_FLUSH_INTERVAL ||
        this.unflushedMetaBytes >= META_FLUSH_BYTE_DELTA
      ) {
        this.flushHotMetaInTx(anyWatchRequestedFlush);
      } else if (anyMutated) {
        this.markKvBytesDirtyInTx();
      }

      return {
        ok: true,
        committed: true,
        version: this.cachedVersionClock,
        versions,
      };
    });

    if (
      result.ok &&
      result.committed &&
      committedEvents !== null &&
      options?.onCommittedEvent !== undefined
    ) {
      for (const ev of committedEvents) {
        options.onCommittedEvent(ev);
      }
    }
    return result;
  }

  scanPage(
    cursor: Cursor,
    endBound: Cursor | null,
    limit: number,
    direction: ScanDirection = "asc",
    traceScanId?: number,
    nowMs?: number,
  ): ShardScanPageResult {
    if (!Number.isSafeInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }
    const meta = this.meta();
    if (meta.status === "unused") {
      throw new KeystoneUninitializedShardError(this.shardId, "scan");
    }
    const now = this.effectiveNowMs(nowMs);
    if (direction === "desc") {
      return this.scanPageDesc(meta, cursor, endBound, limit, traceScanId, now);
    }
    if (meta.status === "retired") {
      const movedRetired = this.movedIfPastHi(cursor, meta);
      if (movedRetired !== null) return movedRetired;
    }
    if (cursor.lt(meta.lo)) {
      throw new KeystoneKeyOutOfRangeError(this.shardId);
    }
    const moved = this.movedIfPastHi(cursor, meta);
    if (moved !== null) {
      if (traceScanId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "scan_moved", {
          scanId: traceScanId,
          shardId: this.shardId,
          rightShardId: moved.rightShardId,
        });
      }
      return moved;
    }
    if (this.retryIfMergingPastHi(cursor, meta)) {
      return { ok: false, code: "RETRY" };
    }

    const rows =
      endBound === null
        ? this.sql
            .exec(
              `SELECT key, value, expires_at_ms FROM keystone_kv
               WHERE key >= ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)
               ORDER BY key ASC LIMIT ?`,
              cursor.toBytes(),
              now,
              limit,
            )
            .toArray()
        : this.sql
            .exec(
              `SELECT key, value, expires_at_ms FROM keystone_kv
               WHERE key >= ? AND key < ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)
               ORDER BY key ASC LIMIT ?`,
              cursor.toBytes(),
              endBound.toBytes(),
              now,
              limit,
            )
            .toArray();

    const entries: KvEntry[] = rows.map((row) => {
      const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
      return {
        key: toTerm(row["key"]),
        value: toEncodedValue(row["value"]),
        ...(expiresAtMs !== null ? { expiresAtMs } : {}),
      };
    });

    const last = entries.at(-1);
    if (entries.length === limit && last !== undefined) {
      if (traceScanId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "scan_page", {
          scanId: traceScanId,
          shardId: this.shardId,
          keys: entries.map((e) => e.key.toBytes()),
          exhausted: false,
        });
      }
      return {
        ok: true,
        entries,
        nextCursor: last.key.strictlyAfter(),
        nextShardId: null,
        shardLo: meta.lo,
        shardHi: meta.hi,
      };
    }

    if (traceScanId !== undefined) {
      KEYSTONE_TRACE.emit("keystone-shard", "scan_page", {
        scanId: traceScanId,
        shardId: this.shardId,
        keys: entries.map((e) => e.key.toBytes()),
        exhausted: true,
      });
    }

    const reachedEndBound = meta.hi === null || (endBound !== null && meta.hi.gte(endBound));
    if (reachedEndBound) {
      return {
        ok: true,
        entries,
        nextCursor: null,
        nextShardId: null,
        shardLo: meta.lo,
        shardHi: meta.hi,
      };
    }

    return {
      ok: true,
      entries,
      nextCursor: meta.hi.toCursor(),
      nextShardId: meta.rightShardId,
      shardLo: meta.lo,
      shardHi: meta.hi,
    };
  }

  private scanPageDesc(
    meta: ShardMeta,
    startBound: Cursor,
    endBound: Cursor | null,
    limit: number,
    traceScanId?: number,
    nowMs?: number,
  ): ShardScanPageResult {
    const now = this.effectiveNowMs(nowMs);
    const moved = this.movedIfPastHiDesc(endBound, meta);
    if (moved !== null) {
      if (traceScanId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "desc_scan_moved", {
          scanId: traceScanId,
          shardId: this.shardId,
          rightShardId: moved.rightShardId,
        });
      }
      return moved;
    }
    if (this.retryIfMergingPastHiDesc(endBound, meta)) {
      return { ok: false, code: "RETRY" };
    }

    if (endBound !== null && endBound.lte(meta.lo)) {
      throw new KeystoneKeyOutOfRangeError(this.shardId);
    }

    if (endBound !== null && startBound.gte(endBound)) {
      return {
        ok: true,
        entries: [],
        nextCursor: null,
        nextShardId: null,
        shardLo: meta.lo,
        shardHi: meta.hi,
      };
    }

    const rows =
      endBound === null
        ? this.sql
            .exec(
              `SELECT key, value, expires_at_ms FROM keystone_kv
               WHERE key >= ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)
               ORDER BY key DESC LIMIT ?`,
              startBound.toBytes(),
              now,
              limit,
            )
            .toArray()
        : this.sql
            .exec(
              `SELECT key, value, expires_at_ms FROM keystone_kv
               WHERE key >= ? AND key < ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)
               ORDER BY key DESC LIMIT ?`,
              startBound.toBytes(),
              endBound.toBytes(),
              now,
              limit,
            )
            .toArray();

    const entries: KvEntry[] = rows.map((row) => {
      const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
      return {
        key: toTerm(row["key"]),
        value: toEncodedValue(row["value"]),
        ...(expiresAtMs !== null ? { expiresAtMs } : {}),
      };
    });

    const last = entries.at(-1);
    if (entries.length === limit && last !== undefined) {
      if (traceScanId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "desc_scan_page", {
          scanId: traceScanId,
          shardId: this.shardId,
          keys: entries.map((e) => e.key.toBytes()),
          exhausted: false,
        });
      }
      if (last.key.lte(startBound)) {
        return {
          ok: true,
          entries,
          nextCursor: null,
          nextShardId: null,
          shardLo: meta.lo,
          shardHi: meta.hi,
        };
      }
      return {
        ok: true,
        entries,
        nextCursor: Cursor.at(last.key),
        nextShardId: null,
        shardLo: meta.lo,
        shardHi: meta.hi,
      };
    }

    if (traceScanId !== undefined) {
      KEYSTONE_TRACE.emit("keystone-shard", "desc_scan_page", {
        scanId: traceScanId,
        shardId: this.shardId,
        keys: entries.map((e) => e.key.toBytes()),
        exhausted: true,
      });
    }

    const reachedStartBound = meta.lo.lte(startBound);
    if (reachedStartBound) {
      return {
        ok: true,
        entries,
        nextCursor: null,
        nextShardId: null,
        shardLo: meta.lo,
        shardHi: meta.hi,
      };
    }

    return {
      ok: true,
      entries,
      nextCursor: meta.lo.toCursor(),
      nextShardId: null,
      shardLo: meta.lo,
      shardHi: meta.hi,
    };
  }

  // Exact range count over [cursor, min(endBound, meta.hi)) owned by this shard.
  // Mirrors scanPage's B-link traversal so multi-shard prefix counts never double-count
  // or skip keys under live splits (proved in spec/keystone-shard.spock).
  countRange(
    cursor: Cursor,
    endBound: Cursor | null,
    traceCountId?: number,
    nowMs?: number,
  ): ShardCountRangeResult {
    const meta = this.meta();
    if (meta.status === "unused") {
      throw new KeystoneUninitializedShardError(this.shardId, "count");
    }
    if (meta.status === "retired") {
      const movedRetired = this.movedIfPastHi(cursor, meta);
      if (movedRetired !== null) return movedRetired;
    }
    if (cursor.lt(meta.lo)) {
      throw new KeystoneKeyOutOfRangeError(this.shardId);
    }
    if (endBound !== null && cursor.gte(endBound)) {
      return {
        ok: true,
        count: 0,
        nextCursor: null,
        nextShardId: null,
        shardHi: meta.hi,
      };
    }
    const now = this.effectiveNowMs(nowMs);

    if (this.retryIfMergingPastHi(cursor, meta)) {
      return { ok: false, code: "RETRY" };
    }
    if (meta.hi !== null && cursor.gte(meta.hi)) {
      if (meta.rightShardId === null) {
        throw new Error(`Invariant violation: shard ${this.shardId} has hi without rightShardId`);
      }
      if (traceCountId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "count_step", {
          countId: traceCountId,
          shardId: this.shardId,
          moved: true,
          count: 0,
        });
      }
      return {
        ok: false,
        code: "MOVED",
        splitKey: meta.hi,
        rightShardId: meta.rightShardId,
      };
    }

    let effectiveEnd: Cursor | null = endBound;
    if (meta.hi !== null) {
      const hiCursor = meta.hi.toCursor();
      if (effectiveEnd === null || hiCursor.lt(effectiveEnd)) {
        effectiveEnd = hiCursor;
      }
    }

    const row =
      effectiveEnd !== null
        ? this.sql
            .exec(
              `SELECT COUNT(*) AS cnt FROM keystone_kv
               WHERE key >= ? AND key < ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)`,
              cursor.toBytes(),
              effectiveEnd.toBytes(),
              now,
            )
            .one()
        : this.sql
            .exec(
              `SELECT COUNT(*) AS cnt FROM keystone_kv
               WHERE key >= ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)`,
              cursor.toBytes(),
              now,
            )
            .one();
    const count = toNumber(row["cnt"]);

    if (traceCountId !== undefined) {
      KEYSTONE_TRACE.emit("keystone-shard", "count_step", {
        countId: traceCountId,
        shardId: this.shardId,
        moved: false,
        count,
      });
    }

    const reachedEndBound = meta.hi === null || (endBound !== null && meta.hi.gte(endBound));
    if (reachedEndBound) {
      return {
        ok: true,
        count,
        nextCursor: null,
        nextShardId: null,
        shardHi: meta.hi,
      };
    }

    return {
      ok: true,
      count,
      nextCursor: meta.hi.toCursor(),
      nextShardId: meta.rightShardId,
      shardHi: meta.hi,
    };
  }

  // Read all physically stored rows with key >= minKey (including version & expires_at_ms) for split recovery.
  rawEntriesFrom(minKey: OrderedTerm): readonly KvEntry[] {
    const rows = this.sql
      .exec(
        "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key >= ? ORDER BY key ASC",
        minKey.toBytes(),
      )
      .toArray();
    return rows.map((row) => {
      const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
      return {
        key: toTerm(row["key"]),
        value: toEncodedValue(row["value"]),
        version: LamportVersion.parse(toNumber(row["version"])),
        ...(expiresAtMs !== null ? { expiresAtMs } : {}),
      };
    });
  }

  // Align a candidate split point to an exact colocationDepth prefix boundary strictly inside
  // (meta.lo, meta.hi) with at least 1 row on each side. Returns null if the shard holds only
  // one colocation group (unsplittable without violating entity-group colocation).
  private alignSplitPointToGroup(
    candidate: OrderedTerm,
    depth: ColocationDepth,
    meta: ShardMeta,
  ): OrderedTerm | null {
    const groupPrefix = candidate.prefixOfDepth(depth);
    if (groupPrefix === null) return null;

    if (groupPrefix.gt(meta.lo) && (meta.hi === null || groupPrefix.lt(meta.hi))) {
      const hasLeft =
        this.sql
          .exec("SELECT 1 FROM keystone_kv WHERE key < ? LIMIT 1", groupPrefix.toBytes())
          .toArray().length > 0;
      const hasRight =
        this.sql
          .exec("SELECT 1 FROM keystone_kv WHERE key >= ? LIMIT 1", groupPrefix.toBytes())
          .toArray().length > 0;
      if (hasLeft && hasRight) {
        return groupPrefix;
      }
    }

    // Candidate landed in the very first group on this shard: advance to the next group boundary.
    const range = Cursor.prefixRange(groupPrefix);
    if (range.end !== null) {
      const nextRow = this.sql
        .exec(
          "SELECT key FROM keystone_kv WHERE key >= ? ORDER BY key ASC LIMIT 1",
          range.end.toBytes(),
        )
        .toArray()[0];
      if (nextRow !== undefined) {
        const nextGroup = toTerm(nextRow["key"]).prefixOfDepth(depth);
        if (
          nextGroup !== null &&
          nextGroup.gt(meta.lo) &&
          (meta.hi === null || nextGroup.lt(meta.hi))
        ) {
          const hasLeft =
            this.sql
              .exec("SELECT 1 FROM keystone_kv WHERE key < ? LIMIT 1", nextGroup.toBytes())
              .toArray().length > 0;
          if (hasLeft) {
            return nextGroup;
          }
        }
      }
    }
    return null;
  }

  // Pick the row-count median key strictly inside (lo, hi), or null if < 2 keys.
  pickMedianSplitKey(): OrderedTerm | null {
    const meta = this.meta();
    const total = this.rowCount();
    if (total < 2) return null;
    const offset = Math.floor(total / 2);
    const rows = this.sql
      .exec("SELECT key FROM keystone_kv ORDER BY key ASC LIMIT 1 OFFSET ?", offset)
      .toArray();
    if (rows[0] === undefined) return null;
    const rawMid = toTerm(rows[0]["key"]);
    const depth = this.colocationDepth();
    const mid = depth !== null ? this.alignSplitPointToGroup(rawMid, depth, meta) : rawMid;
    if (mid === null) return null;
    if (mid.lte(meta.lo)) return null;
    if (meta.hi !== null && mid.gte(meta.hi)) return null;
    return mid;
  }

  // Pick the byte-weighted median key strictly inside (lo, hi) so skewed value
  // sizes still cut storage ~50/50 while leaving at least 1 row on each side.
  pickByteMedianSplitKey(): OrderedTerm | null {
    const meta = this.meta();
    const totalRows = this.rowCount();
    if (totalRows < 2) return null;
    const totalBytes = this.kvBytes();
    if (totalBytes <= 0) {
      return this.pickMedianSplitKey();
    }

    const halfBytes = Math.floor(totalBytes / 2);
    const rows = this.sql
      .exec(
        `SELECT key, row_idx FROM (
           SELECT key,
                  ROW_NUMBER() OVER (ORDER BY key ASC) AS row_idx,
                  SUM(LENGTH(key) + LENGTH(value)) OVER (ORDER BY key ASC) AS cum_bytes
           FROM keystone_kv
         )
         WHERE cum_bytes > ?
         ORDER BY key ASC
         LIMIT 1`,
        halfBytes,
      )
      .toArray();

    let candidate: OrderedTerm | null = null;
    const picked = rows[0];
    if (picked !== undefined) {
      const rowIndex = toNumber(picked["row_idx"]);
      if (rowIndex <= 1) {
        // First row alone exceeds half the bytes: pick the second row so both sides keep >= 1 row.
        const second = this.sql
          .exec("SELECT key FROM keystone_kv ORDER BY key ASC LIMIT 1 OFFSET 1")
          .toArray();
        if (second[0] !== undefined) {
          candidate = toTerm(second[0]["key"]);
        }
      } else {
        candidate = toTerm(picked["key"]);
      }
    }

    const depth = this.colocationDepth();
    if (candidate !== null && depth !== null) {
      candidate = this.alignSplitPointToGroup(candidate, depth, meta);
    }

    if (
      candidate !== null &&
      candidate.gt(meta.lo) &&
      (meta.hi === null || candidate.lt(meta.hi))
    ) {
      return candidate;
    }
    return this.pickMedianSplitKey();
  }

  // Split step 1: persist split intent, freeze [mid, hi), and capture right-half payload.
  beginSplit(rightShardId: ShardId, explicitMid?: OrderedTerm): SplitCopyPayload | null {
    const payload = this.runMutatingTx((): SplitCopyPayload | null => {
      const meta = this.meta();
      if (meta.status !== "active") return null;
      // Hydrate and flush kv_bytes / version_clock before freezing and snapshotting so a cold
      // shard recovers any unflushed Lamport versions from outbox/watch_log before splitting.
      this.hydrateHotMeta();
      this.flushHotMetaInTx();

      const depth = this.cachedColocationDepth;
      const mid = explicitMid ?? this.pickByteMedianSplitKey();
      if (mid === null) return null;
      if (mid.lte(meta.lo)) {
        throw new KeystoneInvalidSplitPointError(
          "Split point must be strictly greater than shard lo",
        );
      }
      if (meta.hi !== null && mid.gte(meta.hi)) {
        throw new KeystoneInvalidSplitPointError("Split point must be strictly less than shard hi");
      }
      if (depth !== null) {
        const aligned = mid.prefixOfDepth(depth);
        if (aligned === null || !aligned.equals(mid)) {
          throw new KeystoneInvalidSplitPointError(
            `Split point must be aligned to colocationDepth=${depth} boundary`,
          );
        }
      }

      const midBytes = mid.toBytes();
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'splitting', split_mid = ?, split_right_id = ?, split_from_id = ?
         WHERE id = 1`,
        midBytes,
        rightShardId,
        this.shardId,
      );

      const rightRows = this.sql
        .exec(
          "SELECT key, value, version, expires_at_ms FROM keystone_kv WHERE key >= ? ORDER BY key ASC",
          midBytes,
        )
        .toArray();
      const entries: KvEntry[] = rightRows.map((row) => {
        const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
        return {
          key: toTerm(row["key"]),
          value: toEncodedValue(row["value"]),
          version: LamportVersion.parse(toNumber(row["version"])),
          ...(expiresAtMs !== null ? { expiresAtMs } : {}),
        };
      });

      const rightOutboxRows = this.sql
        .exec(
          "SELECT seq, key, op, version, value FROM keystone_outbox WHERE key >= ? ORDER BY seq ASC",
          midBytes,
        )
        .toArray();
      const outbox: OutboxEntry[] = rightOutboxRows.map((row) => ({
        seq: OutboxSeq.parse(toNumber(row["seq"])),
        key: toTerm(row["key"]),
        op: toOutboxOp(row["op"]),
        version: LamportVersion.parse(toNumber(row["version"])),
        value:
          row["value"] === null || row["value"] === undefined ? null : toEncodedValue(row["value"]),
      }));
      const clockRow = this.sql
        .exec(
          "SELECT version_clock, outbox_enabled, jurisdiction, colocation_depth FROM keystone_meta WHERE id = 1",
        )
        .one();
      const blobGc = this.retiredBlobGcForOutbox(outbox);

      return {
        lo: mid,
        hi: meta.hi,
        rightShardId: meta.rightShardId,
        entries,
        jurisdiction: Jurisdiction.parseNullable(toStringOrNull(clockRow["jurisdiction"])),
        colocationDepth: ColocationDepth.parseNullable(
          toNullableNumber(clockRow["colocation_depth"]),
        ),
        versionClock: LamportVersion.parse(toNumber(clockRow["version_clock"])),
        outboxEnabled: toNumber(clockRow["outbox_enabled"]) !== 0,
        outbox,
        ...(blobGc.length > 0 ? { blobGc } : {}),
      };
    });

    if (payload !== null) {
      KEYSTONE_TRACE.emit("keystone-shard", "split_begin", {
        shardId: this.shardId,
        rightShardId,
        mid: payload.lo.toBytes(),
      });
    }
    return payload;
  }

  // Split step 2 (logical-copy path / local dev / retries): idempotent restore on R.
  // Ignores duplicate or late deliveries once R is no longer 'unused'.
  // Reports `matches: true` only when R is active with this split's exact lower bound
  // (preventing cutover onto an accidentally root-initialized or mismatched shard).
  applySplitCopy(
    payload: SplitCopyPayload,
    table?: string,
  ): {
    readonly applied: boolean;
    readonly matches: boolean;
    readonly versionClock: LamportVersion;
  } {
    const outcome = this.runMutatingTx(() => {
      const meta = this.meta();
      const incomingJurisdiction = payload.jurisdiction ?? null;
      const incomingColocationDepth = payload.colocationDepth ?? null;
      if (meta.status !== "unused") {
        const matches =
          meta.status === "active" &&
          meta.lo.equals(payload.lo) &&
          !meta.lo.isEmpty() &&
          this.jurisdiction() === incomingJurisdiction &&
          this.colocationDepth() === incomingColocationDepth;
        return { applied: false, matches, versionClock: this.versionClock() };
      }

      let totalBytes = 0;
      for (const entry of payload.entries) {
        const keyBytes = entry.key.toBytes();
        const valueBytes = entry.value.toBytes();
        const entryVersion = entry.version ?? LamportVersion.ZERO;
        const expiresAtMs =
          entry.expiresAtMs !== undefined && entry.expiresAtMs !== null ? entry.expiresAtMs : null;
        totalBytes += keyBytes.byteLength + valueBytes.byteLength;
        this.sql.exec(
          "INSERT OR REPLACE INTO keystone_kv (key, value, version, expires_at_ms) VALUES (?, ?, ?, ?)",
          keyBytes,
          valueBytes,
          entryVersion,
          expiresAtMs,
        );
      }

      if (payload.outbox !== undefined) {
        for (const ev of payload.outbox) {
          this.sql.exec(
            "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, ?, ?, ?)",
            ev.key.toBytes(),
            ev.op,
            ev.version,
            ev.value !== null ? ev.value.toBytes() : null,
          );
        }
      }

      if (payload.blobGc !== undefined) {
        for (const entry of payload.blobGc) {
          this.sql.exec(
            "INSERT OR REPLACE INTO keystone_blob_gc (r2_key, state, delete_after_ms) VALUES (?, ?, ?)",
            entry.r2Key,
            entry.state,
            entry.deleteAfterMs,
          );
        }
      }

      const outboxEnabled =
        payload.outboxEnabled === true ||
        (payload.outbox !== undefined && payload.outbox.length > 0);
      const splitClock = payload.versionClock ?? 0;
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', lo = ?, hi = ?, right_shard_id = ?,
             split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             split_epoch = 0, stats_seq = 0, kv_bytes = ?, kv_bytes_dirty = 0, table_name = COALESCE(?, table_name),
             jurisdiction = ?, colocation_depth = ?,
             version_clock = ?, outbox_enabled = ?, watch_compacted_through = ?
         WHERE id = 1`,
        payload.lo.toBytes(),
        payload.hi !== null ? payload.hi.toBytes() : null,
        payload.rightShardId,
        totalBytes,
        table ?? null,
        incomingJurisdiction,
        incomingColocationDepth,
        splitClock,
        outboxEnabled ? 1 : 0,
        splitClock,
      );
      this.invalidateHotMeta();
      return { applied: true, matches: true, versionClock: LamportVersion.parse(splitClock) };
    });

    KEYSTONE_TRACE.emit("keystone-shard", "split_copy", {
      shardId: this.shardId,
      applied: outcome.applied,
      ...(outcome.applied
        ? { lo: payload.lo.toBytes(), hi: payload.hi !== null ? payload.hi.toBytes() : null }
        : {}),
    });
    return outcome;
  }

  // Split step 2 (edge snapshot path): after R restores L's verbatim SQLite
  // snapshot, R sees split_from_id !== this.shardId, drops keys < mid, purges cloned
  // Durability rows, and activates itself.
  settleFromSnapshot(
    expectedLo?: OrderedTerm,
    table?: string,
    opts?: { readonly skipDurabilitySettle?: boolean },
  ): {
    readonly settled: boolean;
    readonly versionClock: LamportVersion;
    readonly splitKey: OrderedTerm | null;
  } {
    const outcome = this.runMutatingTx(
      (): {
        settled: boolean;
        emitted: boolean;
        lo: OrderedTerm | null;
        hi: OrderedTerm | null;
        versionClock: LamportVersion;
      } => {
        const row = this.sql
          .exec(
            "SELECT status, lo, hi, right_shard_id, split_mid, split_right_id, split_from_id FROM keystone_meta WHERE id = 1",
          )
          .one();
        const status = toShardStatus(row["status"]);
        const splitFromId = toStringOrNull(row["split_from_id"]);
        if (status === "active" && splitFromId === null) {
          const currentLo = toTerm(row["lo"]);
          const matches =
            expectedLo !== undefined ? currentLo.equals(expectedLo) : !currentLo.isEmpty();
          return {
            settled: matches,
            emitted: false,
            lo: matches ? currentLo : null,
            hi: null,
            versionClock: this.versionClock(),
          };
        }
        const splitMid = toNullableTerm(row["split_mid"]);
        if (
          status !== "splitting" ||
          splitMid === null ||
          splitFromId === null ||
          splitFromId === this.shardId ||
          (expectedLo !== undefined && !splitMid.equals(expectedLo))
        ) {
          return {
            settled: false,
            emitted: false,
            lo: null,
            hi: null,
            versionClock: this.versionClock(),
          };
        }

        const splitMidBytes = splitMid.toBytes();
        this.sql.exec("DELETE FROM keystone_kv WHERE key < ?", splitMidBytes);
        this.sql.exec("DELETE FROM keystone_outbox WHERE key < ?", splitMidBytes);
        this.sql.exec("DELETE FROM keystone_watch_log");
        // Drop cloned GC intents on R EXCEPT retired blobs pinned by R's surviving outbox rows:
        // R takes over GC ownership for blobs referenced by its own outbox so L never deletes
        // R's outbox-pinned blobs after L's own outbox drains (spec/keystone-blobs.spock).
        const survivingOutboxBlobKeys = new Set<string>();
        const survivingOutbox = this.sql
          .exec("SELECT value FROM keystone_outbox WHERE value IS NOT NULL")
          .toArray();
        for (const obRow of survivingOutbox) {
          const valBytes = toBytes(obRow["value"]);
          if (isBlobRefBytes(valBytes)) {
            const ref = decodeBlobRef(valBytes);
            if (ref !== null) survivingOutboxBlobKeys.add(ref.key);
          }
        }
        const allGcRows = this.sql.exec("SELECT r2_key, state FROM keystone_blob_gc").toArray();
        for (const gcRow of allGcRows) {
          const r2Key = String(gcRow["r2_key"]);
          const gcState = String(gcRow["state"]);
          if (gcState !== "retired" || !survivingOutboxBlobKeys.has(r2Key)) {
            this.sql.exec("DELETE FROM keystone_blob_gc WHERE r2_key = ?", r2Key);
          }
        }
        this.sql.exec(
          `UPDATE keystone_meta
           SET status = 'active', lo = ?, split_mid = NULL, split_right_id = NULL,
               split_from_id = NULL, split_epoch = 0, stats_seq = 0,
               version_clock = MAX(version_clock, COALESCE((SELECT MAX(version) FROM keystone_outbox), 0)),
               watch_compacted_through = MAX(version_clock, COALESCE((SELECT MAX(version) FROM keystone_outbox), 0)),
               table_name = COALESCE(?, table_name)
           WHERE id = 1`,
          splitMidBytes,
          table ?? null,
        );
        if (opts?.skipDurabilitySettle !== true) {
          // Delegate cloned Durability table cleanup to DurabilityShard (default drops
          // all cloned shard-control calls/memos/alarms on R).
          const shard = new DurabilityShard<OrderedTerm>({
            selfId: this.shardId,
            storage: { sql: this.sql, transactionSync: (fn) => this.txHost.transactionSync(fn) },
          });
          shard.settleRightSync({ splitId: this.shardId, splitPoint: splitMid });
        }
        this.recomputeKvBytes();
        this.invalidateHotMeta();
        return {
          settled: true,
          emitted: true,
          lo: splitMid,
          hi: toNullableTerm(row["hi"]),
          versionClock: this.versionClock(),
        };
      },
    );

    if (outcome.emitted && outcome.lo !== null) {
      KEYSTONE_TRACE.emit("keystone-shard", "split_copy", {
        shardId: this.shardId,
        applied: true,
        lo: outcome.lo.toBytes(),
        hi: outcome.hi !== null ? outcome.hi.toBytes() : null,
      });
    }
    return {
      settled: outcome.settled,
      versionClock: outcome.versionClock,
      splitKey: outcome.lo,
    };
  }

  // Split step 3 (cutover on L): shrink [lo, mid), link right -> R, drop keys >= mid.
  // Rejects unsettled snapshots (`split_from_id !== this.shardId`) and mismatched rightShardId.
  commitSplit(expectedRightShardId?: ShardId): SplitNotice | null {
    const notice = this.runMutatingTx((): SplitNotice | null => {
      const row = this.sql.exec("SELECT split_from_id FROM keystone_meta WHERE id = 1").one();
      const splitFromId = toStringOrNull(row["split_from_id"]);
      const meta = this.meta();
      if (meta.status !== "splitting" || meta.split === null) {
        return null;
      }
      if (splitFromId !== this.shardId) {
        return null;
      }
      if (expectedRightShardId !== undefined && meta.split.rightShardId !== expectedRightShardId) {
        return null;
      }
      const { mid, rightShardId } = meta.split;
      const midBytes = mid.toBytes();
      this.hydrateHotMeta();
      // Transfer GC ownership of retired blobs pinned by moved outbox rows to R so L never
      // deletes an R2 blob still referenced by R's undrained outbox once L's own outbox empties.
      const movedOutboxRows = this.sql
        .exec("SELECT value FROM keystone_outbox WHERE key >= ? AND value IS NOT NULL", midBytes)
        .toArray();
      for (const obRow of movedOutboxRows) {
        const valBytes = toBytes(obRow["value"]);
        if (isBlobRefBytes(valBytes)) {
          const ref = decodeBlobRef(valBytes);
          if (ref !== null) {
            this.sql.exec(
              "DELETE FROM keystone_blob_gc WHERE r2_key = ? AND state = 'retired'",
              ref.key,
            );
          }
        }
      }
      this.sql.exec("DELETE FROM keystone_kv WHERE key >= ?", midBytes);
      this.sql.exec("DELETE FROM keystone_outbox WHERE key >= ?", midBytes);
      this.flushHotMetaInTx();
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', hi = ?, right_shard_id = ?,
             split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             split_epoch = split_epoch + 1, stats_seq = 0
         WHERE id = 1`,
        midBytes,
        rightShardId,
      );
      this.recomputeKvBytes();
      this.invalidateHotMeta();
      return { splitKey: mid, rightShardId, splitVersion: this.versionClock() };
    });

    if (notice !== null) {
      KEYSTONE_TRACE.emit("keystone-shard", "split_commit", {
        shardId: this.shardId,
        mid: notice.splitKey.toBytes(),
        rightShardId: notice.rightShardId,
      });
    }
    return notice;
  }

  // Failed split recovery: cancel Splitting back to Active, unfreezing [mid, hi).
  abortSplit(expectedRightShardId?: ShardId): boolean {
    const aborted = this.runMutatingTx(() => {
      const row = this.sql.exec("SELECT split_from_id FROM keystone_meta WHERE id = 1").one();
      const splitFromId = toStringOrNull(row["split_from_id"]);
      const meta = this.meta();
      if (meta.status !== "splitting" || splitFromId !== this.shardId) return false;
      if (expectedRightShardId !== undefined && meta.split?.rightShardId !== expectedRightShardId) {
        return false;
      }
      this.hydrateHotMeta();
      this.flushHotMetaInTx();
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             split_epoch = split_epoch + 1
         WHERE id = 1`,
      );
      this.invalidateHotMeta();
      return true;
    });

    if (aborted) {
      KEYSTONE_TRACE.emit("keystone-shard", "split_abort", {
        shardId: this.shardId,
      });
    }
    return aborted;
  }

  private commitBlobInTx(value: EncodedValue): void {
    const ref = value.asBlobRef();
    if (ref === null) return;
    this.sql.exec("DELETE FROM keystone_blob_gc WHERE r2_key = ?", ref.key);
  }

  private retireBlobInTx(oldValue: EncodedValue | null, retireAfterMs: number): void {
    if (oldValue === null) return;
    const ref = oldValue.asBlobRef();
    if (ref === null) return;
    this.sql.exec(
      "INSERT OR REPLACE INTO keystone_blob_gc (r2_key, state, delete_after_ms) VALUES (?, 'retired', ?)",
      ref.key,
      retireAfterMs,
    );
  }

  private retireBlobBytesInTx(rawBytes: Uint8Array, retireAfterMs: number): void {
    if (!isBlobRefBytes(rawBytes)) return;
    const ref = decodeBlobRef(rawBytes);
    this.sql.exec(
      "INSERT OR REPLACE INTO keystone_blob_gc (r2_key, state, delete_after_ms) VALUES (?, 'retired', ?)",
      ref.key,
      retireAfterMs,
    );
  }

  // Record a pre-upload R2 blob intent BEFORE calling R2.put() so a DO crash mid-upload
  // never leaves a permanent R2 orphan (proved in spec/keystone-blobs.spock).
  recordPendingBlob(r2Key: string, deleteAfterMs: number): void {
    this.runMutatingTx(() => {
      this.sql.exec(
        "INSERT OR REPLACE INTO keystone_blob_gc (r2_key, state, delete_after_ms) VALUES (?, 'pending', ?)",
        r2Key,
        deleteAfterMs,
      );
    });
  }

  // Mark an uncommitted pre-uploaded blob (e.g. CAS failure, MOVED, tx conflict) due for immediate GC.
  markPendingBlobDue(r2Keys: readonly string[], nowMs: number): void {
    if (r2Keys.length === 0) return;
    this.runMutatingTx(() => {
      for (const r2Key of r2Keys) {
        this.sql.exec(
          "UPDATE keystone_blob_gc SET delete_after_ms = ? WHERE r2_key = ? AND state = 'pending'",
          nowMs,
          r2Key,
        );
      }
    });
  }

  readDueBlobGc(nowMs: number, limit: number, includeRetired: boolean): readonly BlobGcEntry[] {
    const rows = includeRetired
      ? this.sql
          .exec(
            `SELECT r2_key, state, delete_after_ms FROM keystone_blob_gc
             WHERE delete_after_ms <= ?
             ORDER BY delete_after_ms ASC
             LIMIT ?`,
            nowMs,
            limit,
          )
          .toArray()
      : this.sql
          .exec(
            `SELECT r2_key, state, delete_after_ms FROM keystone_blob_gc
             WHERE state = 'pending' AND delete_after_ms <= ?
             ORDER BY delete_after_ms ASC
             LIMIT ?`,
            nowMs,
            limit,
          )
          .toArray();
    return rows.map((row) => ({
      r2Key: String(row["r2_key"]),
      state: row["state"] === "pending" ? "pending" : "retired",
      deleteAfterMs: toNumber(row["delete_after_ms"]),
    }));
  }

  ackBlobGc(r2Keys: readonly string[]): void {
    if (r2Keys.length === 0) return;
    this.runMutatingTx(() => {
      for (const r2Key of r2Keys) {
        this.sql.exec("DELETE FROM keystone_blob_gc WHERE r2_key = ?", r2Key);
      }
    });
  }

  nextBlobGcDeadlineMs(includeRetired = true): number | null {
    const row = includeRetired
      ? this.sql.exec("SELECT MIN(delete_after_ms) AS next_ms FROM keystone_blob_gc").one()
      : this.sql
          .exec(
            "SELECT MIN(delete_after_ms) AS next_ms FROM keystone_blob_gc WHERE state = 'pending'",
          )
          .one();
    return toNullableNumber(row["next_ms"]);
  }

  pendingBlobGcCount(): number {
    const row = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_blob_gc").one();
    return toNumber(row["cnt"]);
  }

  // Return retired blob GC entries whose r2_key is referenced by any entry in `outbox`.
  // Used during shard splits to transfer GC ownership of outbox-pinned blobs from L to R.
  retiredBlobGcForOutbox(outbox: readonly OutboxEntry[]): readonly SplitBlobGcEntry[] {
    if (outbox.length === 0) return [];
    const r2Keys = new Set<string>();
    for (const ev of outbox) {
      const ref = ev.value?.asBlobRef() ?? null;
      if (ref !== null) {
        r2Keys.add(ref.key);
      }
    }
    if (r2Keys.size === 0) return [];
    const out: SplitBlobGcEntry[] = [];
    for (const r2Key of r2Keys) {
      const rows = this.sql
        .exec(
          "SELECT r2_key, state, delete_after_ms FROM keystone_blob_gc WHERE r2_key = ? AND state = 'retired'",
          r2Key,
        )
        .toArray();
      for (const row of rows) {
        out.push({
          r2Key: String(row["r2_key"]),
          state: "retired",
          deleteAfterMs: toNumber(row["delete_after_ms"]),
        });
      }
    }
    return out;
  }

  // Zero-Copy Empty-Shard Reclamation (proved in spec/keystone-merge.spock):
  // Phase 0 on L: enter `merging` BEFORE retiring R so stale clients bouncing off retired R
  // get RETRY instead of an L <-> R MOVED ping-pong loop. Writes in [lo, hi) stay 100% online.
  beginMerge(): { readonly rightShardId: ShardId; readonly rightLo: OrderedTerm } | null {
    return this.runMutatingTx(() => {
      const meta = this.meta();
      if (meta.status !== "active" || meta.hi === null || meta.rightShardId === null) {
        return null;
      }
      this.hydrateHotMeta();
      this.flushHotMetaInTx();
      this.sql.exec("UPDATE keystone_meta SET status = 'merging' WHERE id = 1");
      this.invalidateHotMeta();
      return { rightShardId: meta.rightShardId, rightLo: meta.hi };
    });
  }

  // Phase 1 on R: atomically retire this non-root shard if and only if it holds 0 KV rows,
  // 0 outbox rows, and 0 pending blob GC intents. Idempotent when retried by the same leftShardId.
  retireIfEmpty(
    expectedLo: OrderedTerm,
    leftShardId: ShardId,
  ):
    | { readonly retired: false }
    | {
        readonly retired: true;
        readonly newHi: OrderedTerm | null;
        readonly newRightShardId: ShardId | null;
        readonly rightVersionClock: LamportVersion;
      } {
    return this.runMutatingTx(() => {
      const meta = this.meta();
      if (expectedLo.isEmpty() || !meta.lo.equals(expectedLo)) {
        return { retired: false };
      }
      if (meta.status === "retired") {
        if (meta.retiredIntoShardId === leftShardId) {
          return {
            retired: true,
            newHi: meta.hi,
            newRightShardId: meta.rightShardId,
            rightVersionClock: this.versionClock(),
          };
        }
        return { retired: false };
      }
      if (meta.status !== "active") {
        return { retired: false };
      }
      if (this.rowCount() > 0 || this.outboxCount() > 0 || this.pendingBlobGcCount() > 0) {
        return { retired: false };
      }
      this.hydrateHotMeta();
      const clock = this.cachedVersionClock;
      this.flushHotMetaInTx();
      this.sql.exec("DELETE FROM keystone_watch_log");
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'retired',
             split_from_id = ?,
             split_epoch = split_epoch + 1,
             watch_compacted_through = ?
         WHERE id = 1`,
        leftShardId,
        clock,
      );
      this.invalidateHotMeta();
      return {
        retired: true,
        newHi: meta.hi,
        newRightShardId: meta.rightShardId,
        rightVersionClock: clock,
      };
    });
  }

  // Phase 2 on L: absorb retired R's range [R.lo, R.hi) and right link with 0 rows copied,
  // advancing version_clock strictly past max(L.clock, R.clock) for ABA safety.
  commitMerge(
    expectedRightShardId: ShardId,
    newHi: OrderedTerm | null,
    newRightShardId: ShardId | null,
    rightVersionClock: LamportVersion,
  ): MergeNotice | null {
    return this.runMutatingTx(() => {
      const meta = this.meta();
      if (
        meta.status !== "merging" ||
        meta.hi === null ||
        meta.rightShardId !== expectedRightShardId
      ) {
        return null;
      }
      const mergedKey = meta.hi;
      this.hydrateHotMeta();
      const nextClock = LamportVersion.next(
        LamportVersion.parse(Math.max(this.cachedVersionClock, rightVersionClock)),
      );
      this.cachedVersionClock = nextClock;
      this.flushHotMetaInTx();
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active',
             hi = ?,
             right_shard_id = ?,
             version_clock = ?,
             split_epoch = split_epoch + 1,
             stats_seq = 0
         WHERE id = 1`,
        newHi !== null ? newHi.toBytes() : null,
        newRightShardId,
        nextClock,
      );
      this.invalidateHotMeta();
      return {
        leftShardId: this.shardId,
        retiredShardId: expectedRightShardId,
        mergedKey,
        newHi,
      };
    });
  }

  // Phase 1b on L: abort merge if R was no longer empty (a write raced in before retireIfEmpty).
  abortMerge(): boolean {
    return this.runMutatingTx(() => {
      const meta = this.meta();
      if (meta.status !== "merging") return false;
      this.hydrateHotMeta();
      this.flushHotMetaInTx();
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active',
             split_epoch = split_epoch + 1
         WHERE id = 1`,
      );
      this.invalidateHotMeta();
      return true;
    });
  }
}
