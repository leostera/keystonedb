// Pure SQLite state machine for a single KEYSTONE B-link shard DO.
// Directly implements the protocol proved in spec/keystone-shard.spock.

import {
  Cursor,
  DEFAULT_TTL_REAP_BATCH_SIZE,
  DEFAULT_WATCH_LOG_MAX_ROWS,
  KEYSTONE_TRACE,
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
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type KvEntry,
  type OutboxEntry,
  type OutboxOp,
  type ScanDirection,
  type ShardCountRangeResult,
  type ShardGetResult,
  type ShardMeta,
  type ShardPutResult,
  type ShardRmResult,
  type ShardScanPageResult,
  type ShardStatsReport,
  type ShardStatus,
  type SplitCopyPayload,
  type SplitNotice,
  type WatchLogEntry,
  type WatchOp,
} from "@keystonedb/shared";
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

export interface CorePutOptions {
  readonly maxBytes?: number;
  readonly currentBytes?: number;
  readonly retryAfterMs?: number;
  readonly recordOutbox?: boolean;
  readonly maxOutboxRows?: number;
  readonly expiresAtMs?: number | null;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
}

export interface CoreRmOptions {
  readonly recordOutbox?: boolean;
  readonly maxOutboxRows?: number;
  readonly retryAfterMs?: number;
  readonly nowMs?: number;
  readonly watchLogMaxRows?: number;
}

export interface CoreReapOptions {
  readonly watchLogMaxRows?: number;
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
  return EncodedValue.parse(toBytes(value));
}

function toStringOrNull(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") return value;
  throw new TypeError("Expected TEXT or NULL column from SQLite");
}

function toShardStatus(value: unknown): ShardStatus {
  if (value === "unused" || value === "active" || value === "splitting") {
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
  private readonly tx: KeystoneTransactionHost;
  private lastNowMs = 0;

  constructor(shardId: ShardId, sql: KeystoneSqlStorage, tx: KeystoneTransactionHost) {
    this.shardId = shardId;
    this.sql = sql;
    this.tx = tx;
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
    KeystoneShardCore.migrate(createKeystoneMigrationStorage(this.sql, this.tx));
    this.ensureMetaColumns();
    const rows = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_meta").toArray();
    if (toNumber(rows[0]?.["cnt"] ?? 0) === 0) {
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
  }

  private recomputeKvBytes(): number {
    const row = this.sql
      .exec("SELECT COALESCE(SUM(LENGTH(key) + LENGTH(value)), 0) AS total FROM keystone_kv")
      .one();
    const total = toNumber(row["total"]);
    this.sql.exec("UPDATE keystone_meta SET kv_bytes = ? WHERE id = 1", total);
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
    const split =
      status === "splitting" && splitMid !== null && rawSplitRightId !== null
        ? { mid: splitMid, rightShardId: ShardId.parse(rawSplitRightId) }
        : null;
    return {
      status,
      lo: toTerm(row["lo"]),
      hi: toNullableTerm(row["hi"]),
      rightShardId: rawRightShardId !== null ? ShardId.parse(rawRightShardId) : null,
      split,
    };
  }

  splitEpoch(): StatsEpoch {
    const row = this.sql.exec("SELECT split_epoch FROM keystone_meta WHERE id = 1").one();
    return StatsEpoch.parse(toNumber(row["split_epoch"]));
  }

  kvBytes(): number {
    const row = this.sql.exec("SELECT kv_bytes FROM keystone_meta WHERE id = 1").one();
    return toNumber(row["kv_bytes"]);
  }

  versionClock(): LamportVersion {
    const row = this.sql.exec("SELECT version_clock FROM keystone_meta WHERE id = 1").one();
    return LamportVersion.parse(toNumber(row["version_clock"]));
  }

  watchCompactedThrough(): LamportVersion {
    const row = this.sql
      .exec("SELECT watch_compacted_through FROM keystone_meta WHERE id = 1")
      .one();
    return LamportVersion.parse(toNumber(row["watch_compacted_through"]));
  }

  // Earliest pending TTL expiration timestamp on this shard, or null if no TTL keys exist.
  nextTtlDeadlineMs(): number | null {
    const row = this.sql
      .exec(
        "SELECT MIN(expires_at_ms) AS next_exp FROM keystone_kv WHERE expires_at_ms IS NOT NULL",
      )
      .one();
    return toNullableNumber(row["next_exp"]);
  }

  private appendWatchLog(
    version: LamportVersion,
    keyBytes: Uint8Array,
    op: WatchOp,
    valueBytes: Uint8Array | null,
    expiresAtMs: number | null,
    maxRows: number,
  ): void {
    const cap = Math.max(1, maxRows);
    this.sql.exec(
      "INSERT INTO keystone_watch_log (version, key, op, value, expires_at_ms) VALUES (?, ?, ?, ?, ?)",
      version,
      keyBytes,
      op,
      valueBytes,
      expiresAtMs,
    );
    const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM keystone_watch_log").one();
    const count = toNumber(countRow["cnt"]);
    const excess = count - cap;
    if (excess > 0) {
      const oldest = this.sql
        .exec("SELECT version FROM keystone_watch_log ORDER BY version ASC LIMIT ?", excess)
        .toArray();
      const lastTrimmed = oldest.at(-1);
      if (lastTrimmed !== undefined) {
        const cutoff = toNumber(lastTrimmed["version"]);
        this.sql.exec("DELETE FROM keystone_watch_log WHERE version <= ?", cutoff);
        this.sql.exec(
          "UPDATE keystone_meta SET watch_compacted_through = MAX(watch_compacted_through, ?) WHERE id = 1",
          cutoff,
        );
      }
    }
  }

  // Read retained watch events strictly after `afterVersion` matching [prefixStart, prefixEnd).
  // Returns `{ compacted: true }` when the ring buffer has trimmed past `afterVersion`.
  readWatchLogSince(
    afterVersion: LamportVersion,
    prefixStart: OrderedTerm,
    prefixEnd: Cursor | null,
    limit = DEFAULT_WATCH_LOG_MAX_ROWS,
  ): WatchLogReadResult {
    const metaRow = this.sql
      .exec("SELECT version_clock, watch_compacted_through FROM keystone_meta WHERE id = 1")
      .one();
    const currentVersion = LamportVersion.parse(toNumber(metaRow["version_clock"]));
    const compactedThrough = LamportVersion.parse(toNumber(metaRow["watch_compacted_through"]));
    if (afterVersion < compactedThrough) {
      return { compacted: true, currentVersion };
    }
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
              limit,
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
              limit,
            )
            .toArray();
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
    const outcome = this.tx.transactionSync((): CoreReapResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { reaped: [], nextDeadlineMs: null, hasMore: false };
      }

      const fetchLimit = limit + 1;
      const rows =
        meta.status === "splitting" && meta.split !== null
          ? this.sql
              .exec(
                `SELECT key, value FROM keystone_kv
                 WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= ? AND key < ?
                 ORDER BY expires_at_ms ASC, key ASC
                 LIMIT ?`,
                now,
                meta.split.mid.toBytes(),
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
        return { reaped: [], nextDeadlineMs: this.nextTtlDeadlineMs(), hasMore: false };
      }

      const clockRow = this.sql
        .exec("SELECT kv_bytes, version_clock, outbox_enabled FROM keystone_meta WHERE id = 1")
        .one();
      let kvBytes = toNumber(clockRow["kv_bytes"]);
      let version = LamportVersion.parse(toNumber(clockRow["version_clock"]));
      const shouldOutbox = toNumber(clockRow["outbox_enabled"]) !== 0;

      const reaped: WatchLogEntry[] = [];
      for (const row of batch) {
        const keyBytes = toBytes(row["key"]);
        const valueBytes = toBytes(row["value"]);
        const keyTerm = OrderedTerm.parse(keyBytes);
        this.sql.exec("DELETE FROM keystone_kv WHERE key = ?", keyBytes);
        kvBytes = Math.max(0, kvBytes - (keyBytes.byteLength + valueBytes.byteLength));
        version = LamportVersion.next(version);
        if (shouldOutbox) {
          this.sql.exec(
            "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'expire', ?, NULL)",
            keyBytes,
            version,
          );
        }
        this.appendWatchLog(version, keyBytes, "expire", null, null, watchCap);
        reaped.push({
          version,
          key: keyTerm,
          op: "expire",
          value: null,
          expiresAtMs: null,
        });
      }

      this.sql.exec(
        "UPDATE keystone_meta SET kv_bytes = ?, version_clock = ? WHERE id = 1",
        kvBytes,
        version,
      );
      return {
        reaped,
        nextDeadlineMs: this.nextTtlDeadlineMs(),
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
    const row = this.sql.exec("SELECT outbox_enabled FROM keystone_meta WHERE id = 1").one();
    return toNumber(row["outbox_enabled"]) !== 0;
  }

  enableOutbox(): void {
    this.sql.exec("UPDATE keystone_meta SET outbox_enabled = 1 WHERE id = 1");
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
    return this.tx.transactionSync(() => {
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
      return deleted;
    });
  }

  // Increment monotonic per-epoch stats_seq and snapshot telemetry for KeystoneRouterDO.
  nextStatsReport(liveBytes: number, rps: number, updatedAtMs: number): ShardStatsReport {
    return this.tx.transactionSync(() => {
      this.sql.exec("UPDATE keystone_meta SET stats_seq = stats_seq + 1 WHERE id = 1");
      const meta = this.meta();
      const row = this.sql
        .exec("SELECT split_epoch, stats_seq FROM keystone_meta WHERE id = 1")
        .one();
      return {
        shardId: this.shardId,
        lo: meta.lo,
        hi: meta.hi,
        status: meta.status,
        rowCount: this.rowCount(),
        liveBytes,
        rps,
        epoch: StatsEpoch.parse(toNumber(row["split_epoch"])),
        seq: StatsSeq.parse(toNumber(row["stats_seq"])),
        updatedAtMs,
      };
    });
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
    const row = this.sql.exec("SELECT table_name FROM keystone_meta WHERE id = 1").one();
    const raw = toStringOrNull(row["table_name"]);
    return raw !== null && raw.length > 0 ? TableName.parse(raw) : null;
  }

  tableName(): TableName {
    return this.persistedTableName() ?? DEFAULT_TABLE_NAME;
  }

  jurisdiction(): Jurisdiction | null {
    const row = this.sql.exec("SELECT jurisdiction FROM keystone_meta WHERE id = 1").one();
    return Jurisdiction.parseNullable(toStringOrNull(row["jurisdiction"]));
  }

  setJurisdiction(jurisdiction: Jurisdiction | null): void {
    if (jurisdiction === null) return;
    this.tx.transactionSync(() => {
      this.sql.exec(
        "UPDATE keystone_meta SET jurisdiction = COALESCE(jurisdiction, ?) WHERE id = 1",
        jurisdiction,
      );
    });
  }

  isUnsettledSnapshot(): boolean {
    const row = this.sql.exec("SELECT status, split_from_id FROM keystone_meta WHERE id = 1").one();
    const status = toShardStatus(row["status"]);
    const splitFromId = toStringOrNull(row["split_from_id"]);
    return status === "splitting" && splitFromId !== null && splitFromId !== this.shardId;
  }

  setTableName(table: TableName): void {
    this.tx.transactionSync(() => {
      if (this.persistedTableName() === table) return;
      this.sql.exec("UPDATE keystone_meta SET table_name = ? WHERE id = 1", table);
    });
  }

  // Initialize shard 0 as the root leaf covering [-inf, +inf). Idempotent.
  initRoot(table?: TableName, jurisdiction?: Jurisdiction | null): void {
    this.tx.transactionSync(() => {
      const current = this.meta();
      if (current.status !== "unused") {
        if (table !== undefined) {
          this.sql.exec(
            "UPDATE keystone_meta SET table_name = COALESCE(table_name, ?) WHERE id = 1",
            table,
          );
        }
        if (jurisdiction !== undefined && jurisdiction !== null) {
          this.sql.exec(
            "UPDATE keystone_meta SET jurisdiction = COALESCE(jurisdiction, ?) WHERE id = 1",
            jurisdiction,
          );
        }
        return;
      }
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', lo = ?, hi = NULL, right_shard_id = NULL,
             split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             table_name = COALESCE(?, table_name),
             jurisdiction = COALESCE(?, jurisdiction)
         WHERE id = 1`,
        OrderedTerm.EMPTY.toBytes(),
        table ?? null,
        jurisdiction ?? null,
      );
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
    const result = this.tx.transactionSync((): ShardPutResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      if (key.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(key, meta);
      if (moved !== null) return moved;

      // Freeze [mid, hi) while splitting; keys < mid stay writable.
      if (meta.status === "splitting" && meta.split !== null && key.gte(meta.split.mid)) {
        return { ok: false, code: "RETRY" };
      }

      const existing = this.sql
        .exec("SELECT key, value, expires_at_ms FROM keystone_kv WHERE key = ?", keyBytes)
        .toArray();
      const rawRow = existing[0];
      const rawPrevious = rawRow !== undefined ? toEncodedValue(rawRow["value"]) : null;
      const rawExpiresAt = rawRow !== undefined ? toNullableNumber(rawRow["expires_at_ms"]) : null;
      const isLive = rawPrevious !== null && (rawExpiresAt === null || rawExpiresAt > now);
      const previous = isLive ? rawPrevious : null;

      if (expected !== undefined) {
        const matches =
          expected === null ? previous === null : previous !== null && previous.equals(expected);
        if (!matches) {
          return { ok: true, swapped: false, value: previous, previous };
        }
      }

      const newRowBytes = keyBytes.byteLength + valueBytes.byteLength;
      const oldRowBytes = rawPrevious !== null ? keyBytes.byteLength + rawPrevious.byteLength : 0;
      const deltaBytes = newRowBytes - oldRowBytes;
      const storedKvBytes = this.kvBytes();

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
      const clockRow = this.sql
        .exec("SELECT version_clock, outbox_enabled FROM keystone_meta WHERE id = 1")
        .one();
      const nextVersion = LamportVersion.next(
        LamportVersion.parse(toNumber(clockRow["version_clock"])),
      );
      const shouldOutbox =
        options?.recordOutbox === true || toNumber(clockRow["outbox_enabled"]) !== 0;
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
        "INSERT OR REPLACE INTO keystone_kv (key, value, expires_at_ms) VALUES (?, ?, ?)",
        keyBytes,
        valueBytes,
        expiresAtMs,
      );
      this.sql.exec(
        "UPDATE keystone_meta SET kv_bytes = ?, version_clock = ?, outbox_enabled = ? WHERE id = 1",
        nextKvBytes,
        nextVersion,
        shouldOutbox ? 1 : 0,
      );
      if (shouldOutbox) {
        this.sql.exec(
          "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'put', ?, ?)",
          keyBytes,
          nextVersion,
          valueBytes,
        );
      }
      this.appendWatchLog(nextVersion, keyBytes, "put", valueBytes, expiresAtMs, watchCap);
      return {
        ok: true,
        swapped: true,
        value,
        previous,
        ...(shouldOutbox ? { version: nextVersion } : {}),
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

  rm(key: OrderedTerm, expected?: EncodedValue, options?: CoreRmOptions): ShardRmResult {
    const keyBytes = key.toBytes();
    const now = this.effectiveNowMs(options?.nowMs);
    const watchCap = options?.watchLogMaxRows ?? DEFAULT_WATCH_LOG_MAX_ROWS;
    const result = this.tx.transactionSync((): ShardRmResult => {
      const meta = this.meta();
      if (meta.status === "unused") {
        return { ok: false, code: "RETRY" };
      }
      if (key.lt(meta.lo)) {
        throw new KeystoneKeyOutOfRangeError(this.shardId);
      }
      const moved = this.movedIfPastHi(key, meta);
      if (moved !== null) return moved;

      // Freeze [mid, hi) while splitting; keys < mid stay writable.
      if (meta.status === "splitting" && meta.split !== null && key.gte(meta.split.mid)) {
        return { ok: false, code: "RETRY" };
      }

      const existing = this.sql
        .exec("SELECT key, value, expires_at_ms FROM keystone_kv WHERE key = ?", keyBytes)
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
      if (expected !== undefined && !previous.equals(expected)) {
        return { ok: true, deleted: false, previous };
      }
      const removedBytes = keyBytes.byteLength + previous.byteLength;
      const nextKvBytes = Math.max(0, this.kvBytes() - removedBytes);
      const clockRow = this.sql
        .exec("SELECT version_clock, outbox_enabled FROM keystone_meta WHERE id = 1")
        .one();
      const nextVersion = LamportVersion.next(
        LamportVersion.parse(toNumber(clockRow["version_clock"])),
      );
      const shouldOutbox =
        options?.recordOutbox === true || toNumber(clockRow["outbox_enabled"]) !== 0;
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
      this.sql.exec(
        "UPDATE keystone_meta SET kv_bytes = ?, version_clock = ?, outbox_enabled = ? WHERE id = 1",
        nextKvBytes,
        nextVersion,
        shouldOutbox ? 1 : 0,
      );
      if (shouldOutbox) {
        this.sql.exec(
          "INSERT INTO keystone_outbox (key, op, version, value) VALUES (?, 'rm', ?, NULL)",
          keyBytes,
          nextVersion,
        );
      }
      this.appendWatchLog(nextVersion, keyBytes, "rm", null, null, watchCap);
      return {
        ok: true,
        deleted: true,
        previous,
        ...(shouldOutbox ? { version: nextVersion } : {}),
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

  get(key: OrderedTerm, nowMs?: number): ShardGetResult {
    const meta = this.meta();
    if (meta.status === "unused") {
      throw new KeystoneUninitializedShardError(this.shardId, "get");
    }
    if (key.lt(meta.lo)) {
      throw new KeystoneKeyOutOfRangeError(this.shardId);
    }
    const moved = this.movedIfPastHi(key, meta);
    if (moved !== null) return moved;

    const now = this.effectiveNowMs(nowMs);
    const rows = this.sql
      .exec("SELECT key, value, expires_at_ms FROM keystone_kv WHERE key = ?", key.toBytes())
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
      ...(expiresAtMs !== null ? { expiresAtMs } : {}),
    };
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
    const now = this.effectiveNowMs(nowMs);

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

  // Read all physically stored rows with key >= minKey (including expires_at_ms) for split recovery.
  rawEntriesFrom(minKey: OrderedTerm): readonly KvEntry[] {
    const rows = this.sql
      .exec(
        "SELECT key, value, expires_at_ms FROM keystone_kv WHERE key >= ? ORDER BY key ASC",
        minKey.toBytes(),
      )
      .toArray();
    return rows.map((row) => {
      const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
      return {
        key: toTerm(row["key"]),
        value: toEncodedValue(row["value"]),
        ...(expiresAtMs !== null ? { expiresAtMs } : {}),
      };
    });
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
    const mid = toTerm(rows[0]["key"]);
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
    const payload = this.tx.transactionSync((): SplitCopyPayload | null => {
      const meta = this.meta();
      if (meta.status !== "active") return null;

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
          "SELECT key, value, expires_at_ms FROM keystone_kv WHERE key >= ? ORDER BY key ASC",
          midBytes,
        )
        .toArray();
      const entries: KvEntry[] = rightRows.map((row) => {
        const expiresAtMs = toNullableNumber(row["expires_at_ms"]);
        return {
          key: toTerm(row["key"]),
          value: toEncodedValue(row["value"]),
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
        .exec("SELECT version_clock, outbox_enabled, jurisdiction FROM keystone_meta WHERE id = 1")
        .one();

      return {
        lo: mid,
        hi: meta.hi,
        rightShardId: meta.rightShardId,
        entries,
        jurisdiction: Jurisdiction.parseNullable(toStringOrNull(clockRow["jurisdiction"])),
        versionClock: LamportVersion.parse(toNumber(clockRow["version_clock"])),
        outboxEnabled: toNumber(clockRow["outbox_enabled"]) !== 0,
        outbox,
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
    const outcome = this.tx.transactionSync(() => {
      const meta = this.meta();
      const incomingJurisdiction = payload.jurisdiction ?? null;
      if (meta.status !== "unused") {
        const matches =
          meta.status === "active" &&
          meta.lo.equals(payload.lo) &&
          !meta.lo.isEmpty() &&
          this.jurisdiction() === incomingJurisdiction;
        return { applied: false, matches, versionClock: this.versionClock() };
      }

      let totalBytes = 0;
      for (const entry of payload.entries) {
        const keyBytes = entry.key.toBytes();
        const valueBytes = entry.value.toBytes();
        const expiresAtMs =
          entry.expiresAtMs !== undefined && entry.expiresAtMs !== null ? entry.expiresAtMs : null;
        totalBytes += keyBytes.byteLength + valueBytes.byteLength;
        this.sql.exec(
          "INSERT OR REPLACE INTO keystone_kv (key, value, expires_at_ms) VALUES (?, ?, ?)",
          keyBytes,
          valueBytes,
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

      const outboxEnabled =
        payload.outboxEnabled === true ||
        (payload.outbox !== undefined && payload.outbox.length > 0);
      const splitClock = payload.versionClock ?? 0;
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', lo = ?, hi = ?, right_shard_id = ?,
             split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             split_epoch = 0, stats_seq = 0, kv_bytes = ?, table_name = COALESCE(?, table_name),
             jurisdiction = ?,
             version_clock = ?, outbox_enabled = ?, watch_compacted_through = ?
         WHERE id = 1`,
        payload.lo.toBytes(),
        payload.hi !== null ? payload.hi.toBytes() : null,
        payload.rightShardId,
        totalBytes,
        table ?? null,
        incomingJurisdiction,
        splitClock,
        outboxEnabled ? 1 : 0,
        splitClock,
      );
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
  ): { readonly settled: boolean; readonly versionClock: LamportVersion } {
    const outcome = this.tx.transactionSync(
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
            lo: null,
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
        this.sql.exec(
          `UPDATE keystone_meta
           SET status = 'active', lo = ?, split_mid = NULL, split_right_id = NULL,
               split_from_id = NULL, split_epoch = 0, stats_seq = 0,
               watch_compacted_through = version_clock,
               table_name = COALESCE(?, table_name)
           WHERE id = 1`,
          splitMidBytes,
          table ?? null,
        );
        // Clear any Durability job/memo/alarm rows cloned verbatim from L's SQLite snapshot
        // so R neither re-runs L's pending jobs nor collides on split_epoch = 0.
        const durabilityTables = this.sql
          .exec(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('durability_calls', 'durability_memos', 'durability_alarms')",
          )
          .toArray();
        for (const tbl of durabilityTables) {
          const name = tbl["name"];
          if (name === "durability_calls") {
            this.sql.exec("DELETE FROM durability_calls");
          } else if (name === "durability_memos") {
            this.sql.exec("DELETE FROM durability_memos");
          } else if (name === "durability_alarms") {
            this.sql.exec("DELETE FROM durability_alarms");
          }
        }
        this.recomputeKvBytes();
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
    return { settled: outcome.settled, versionClock: outcome.versionClock };
  }

  // Split step 3 (cutover on L): shrink [lo, mid), link right -> R, drop keys >= mid.
  // Rejects unsettled snapshots (`split_from_id !== this.shardId`) and mismatched rightShardId.
  commitSplit(expectedRightShardId?: ShardId): SplitNotice | null {
    const notice = this.tx.transactionSync((): SplitNotice | null => {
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
      this.sql.exec("DELETE FROM keystone_kv WHERE key >= ?", midBytes);
      this.sql.exec("DELETE FROM keystone_outbox WHERE key >= ?", midBytes);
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
    const aborted = this.tx.transactionSync(() => {
      const row = this.sql.exec("SELECT split_from_id FROM keystone_meta WHERE id = 1").one();
      const splitFromId = toStringOrNull(row["split_from_id"]);
      const meta = this.meta();
      if (meta.status !== "splitting" || splitFromId !== this.shardId) return false;
      if (expectedRightShardId !== undefined && meta.split?.rightShardId !== expectedRightShardId) {
        return false;
      }
      this.sql.exec(
        `UPDATE keystone_meta
         SET status = 'active', split_mid = NULL, split_right_id = NULL, split_from_id = NULL,
             split_epoch = split_epoch + 1
         WHERE id = 1`,
      );
      return true;
    });

    if (aborted) {
      KEYSTONE_TRACE.emit("keystone-shard", "split_abort", {
        shardId: this.shardId,
      });
    }
    return aborted;
  }
}
