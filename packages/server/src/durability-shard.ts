// DurabilityShard: shard-aware state splitting, clone fencing, and alarm
// reconciliation for Durability-backed Cloudflare Durable Objects.
//
// Self-contained prototype (zero Keystone-specific imports) designed to be
// dogfooded inside KeystoneDB and upstreamed into `durability/shard`.
//
// Formal invariants proved in `spec/durability-shard.spock` (447/447 Z3):
//   1. Zero-race clone fence (`owner_do_id !== selfId`): a snapshot-cloned right
//      sibling NEVER executes inherited `durability_calls` / `durability_alarms`
//      when its physical DO alarm fires before `settleRight()`.
//   2. No split-brain call/outbox ownership: `R` returns the exact set of
//      `claimedByRight` rows it kept, and `L.commitLeft()` deletes them
//      deterministically (plus cascading `durability_memos` cleanup).
//   3. Post-prune alarm derivation: `pruneUserData()` runs BEFORE `alarms()`
//      and `reconcileAlarms()` inside the same `transactionSync`, so closures
//      query surviving user SQLite tables directly.
//   4. Monotonic outbox sequence & idempotent settle/import retries.

export type ShardSide = "left" | "right";
export type ShardPartitionPhase = "export" | "settle";
export type ShardPartitionDecision = "left" | "right" | "drop";

export type ShardAlarmDecision =
  | { readonly action: "keep" }
  | { readonly action: "drop" }
  | { readonly action: "reschedule"; readonly at: number };

export interface ReconciledShardAlarm {
  readonly name: string;
  readonly channel?: string;
  /** Epoch ms to arm the named alarm at, or `null` to cancel/drop it. */
  readonly at: number | null;
}

export interface DurabilityShardSqlCursor {
  toArray(): Record<string, unknown>[];
  one(): Record<string, unknown>;
}

export interface DurabilityShardSql {
  exec(query: string, ...bindings: unknown[]): DurabilityShardSqlCursor;
}

export interface DurabilityShardStorage {
  readonly sql: DurabilityShardSql;
  transactionSync<T>(fn: () => T): T;
  getAlarm?(): Promise<number | null>;
  setAlarm?(scheduledTime: number | Date): Promise<void>;
  deleteAlarm?(): Promise<void>;
}

export interface DurabilityAlarmScheduler {
  alarm(info?: unknown): Promise<void>;
}

export interface ShardPartitionContext<TSplitPoint> {
  readonly side: ShardSide;
  /**
   * `"export"` during `exportRightSlice()` on L before user tables are pruned;
   * `"settle"` during `settleRight()`, `importRightSlice()`, and `commitLeft()`
   * after user tables only contain `side`'s surviving rows.
   */
  readonly phase: ShardPartitionPhase;
  readonly splitId: string;
  readonly splitPoint: TSplitPoint;
  readonly sql: DurabilityShardSql;
}

export interface PartitionableCall {
  readonly channel: string;
  readonly id: string;
  readonly operation: string;
  readonly payload: unknown;
  readonly status: "pending" | "completed" | "failed";
  readonly attempt: number;
  readonly nextAttemptAt: number;
  readonly generationId: string;
  readonly createdAt: number;
}

export interface PartitionableAlarm {
  readonly channel: string;
  readonly name: string;
  readonly status: "pending" | "failed";
  readonly scheduledAt: number;
  readonly nextAttemptAt: number;
  readonly attempt: number;
  readonly generationId: string;
  readonly createdAt: number;
}

export interface PartitionableOutboxEntry {
  readonly id: string;
  readonly channel: string;
  readonly entryKey: string;
  readonly version: number;
  readonly payload: unknown;
  readonly status: "pending";
  readonly attempt: number;
  readonly nextAttemptAt: number;
  readonly generationId: string;
  readonly createdAt: number;
}

export interface PartitionableSocketEvent {
  readonly channel: string;
  readonly seq: number;
  readonly name: string;
  readonly payload: unknown;
  readonly createdAt: number;
}

export interface ClaimedCallKey {
  readonly channel: string;
  readonly id: string;
}

export interface ClaimedByRight {
  readonly callKeys: ReadonlyArray<ClaimedCallKey>;
  readonly outboxIds: ReadonlyArray<string>;
}

export interface ExportedCallRow {
  readonly channel: string;
  readonly id: string;
  readonly operation: string;
  readonly payloadText: string;
  readonly status: "pending" | "completed" | "failed";
  readonly resultText: string | null;
  readonly attempt: number;
  readonly nextAttemptAt: number;
  readonly lastError: string | null;
  readonly lastErrorName: string | null;
  readonly completedAt: number | null;
  readonly generationId: string;
  readonly createdAt: number;
}

export interface ExportedMemoRow {
  readonly owner: string;
  readonly key: string;
  readonly generationId: string;
  readonly memoKey: string;
  readonly resultText: string;
}

export interface ExportedOutboxRow {
  readonly id: string;
  readonly channel: string;
  readonly entryKey: string;
  readonly version: number;
  readonly payloadText: string;
  readonly status: "pending";
  readonly attempt: number;
  readonly nextAttemptAt: number;
  readonly lastError: string | null;
  readonly lastErrorName: string | null;
  readonly createdAt: number;
  readonly generationId: string;
}

export interface ExportedSocketEventRow {
  readonly channel: string;
  readonly seq: number;
  readonly name: string;
  readonly payloadText: string;
  readonly createdAt: number;
}

export interface RightShardSlice {
  readonly calls: ReadonlyArray<ExportedCallRow>;
  readonly memos: ReadonlyArray<ExportedMemoRow>;
  readonly outbox: ReadonlyArray<ExportedOutboxRow>;
  readonly outboxNextVersion: number | null;
  readonly socketEvents: ReadonlyArray<ExportedSocketEventRow>;
}

export interface SettleRightResult {
  readonly settled: boolean;
  readonly alreadySettled: boolean;
  readonly claimedByRight: ClaimedByRight;
  readonly nextAlarmAt: number | null;
}

export interface CommitLeftResult {
  readonly committed: boolean;
  readonly nextAlarmAt: number | null;
}

export interface DurabilityShardPartitionHooks<TSplitPoint> {
  /** Decides ownership of each row in `durability_calls` (memos follow automatically). */
  readonly calls?: (
    call: PartitionableCall,
    ctx: ShardPartitionContext<TSplitPoint>,
  ) => ShardPartitionDecision;
  /** Decides fate of each existing row in `durability_alarms`. */
  readonly alarms?: (
    alarm: PartitionableAlarm,
    ctx: ShardPartitionContext<TSplitPoint>,
  ) => ShardAlarmDecision;
  /** Decides ownership of each pending row in `durability_outbox`. */
  readonly outbox?: (
    entry: PartitionableOutboxEntry,
    ctx: ShardPartitionContext<TSplitPoint>,
  ) => ShardPartitionDecision;
  /** Decides ownership of each row in `durability_socket_events`. */
  readonly socketEvents?: (
    event: PartitionableSocketEvent,
    ctx: ShardPartitionContext<TSplitPoint>,
  ) => ShardPartitionDecision;
}

export interface DurabilityShardConfig<TSplitPoint> {
  readonly selfId: string;
  readonly storage: DurabilityShardStorage;
  readonly scheduler?: DurabilityAlarmScheduler;
  /**
   * Optional user-table pruner executed inside the same `transactionSync` BEFORE
   * `partition` and `reconcileAlarms` closures run. If the caller already pruned
   * user tables before invoking `settleRight` / `commitLeft`, this can be omitted.
   */
  readonly pruneUserData?: (ctx: ShardPartitionContext<TSplitPoint>) => void;
  /** Per-capability closures to decide what `durability_*` rows stay vs go. */
  readonly partition?: DurabilityShardPartitionHooks<TSplitPoint>;
  /**
   * Derives named alarms from surviving user tables after partition/prune.
   * Works identically on both snapshot-clone and logical-copy splits.
   */
  readonly reconcileAlarms?: (
    ctx: ShardPartitionContext<TSplitPoint>,
  ) => ReadonlyArray<ReconciledShardAlarm>;
  readonly now?: () => number;
}

const DEFAULT_CHANNEL = "default";

const DURABILITY_SHARD_SCHEMA = `
  CREATE TABLE IF NOT EXISTS durability_shard_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    owner_do_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'splitting')),
    split_id TEXT,
    settled_split_id TEXT
  );
`;

function tableOwner(tableName: string, channel: string): string {
  return channel === DEFAULT_CHANNEL ? tableName : JSON.stringify([tableName, channel]);
}

function callKeyToken(channel: string, id: string): string {
  return JSON.stringify([channel, id]);
}

function safeJsonParse(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function toString(value: unknown, fallback = ""): string {
  return typeof value === "string" ? value : fallback;
}

function toNullableString(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function toNumber(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function toNullableNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function toCallStatus(value: unknown): "pending" | "completed" | "failed" {
  if (value === "completed" || value === "failed") return value;
  return "pending";
}

function toAlarmStatus(value: unknown): "pending" | "failed" {
  return value === "failed" ? "failed" : "pending";
}

function existingTables(sql: DurabilityShardSql): Set<string> {
  const rows = sql
    .exec(
      `SELECT name FROM sqlite_master
       WHERE type = 'table' AND name IN (
         'durability_calls',
         'durability_memos',
         'durability_alarms',
         'durability_outbox',
         'durability_outbox_seq',
         'durability_socket_events'
       )`,
    )
    .toArray();
  const names = new Set<string>();
  for (const row of rows) {
    const name = row["name"];
    if (typeof name === "string") names.add(name);
  }
  return names;
}

function tableHasColumn(sql: DurabilityShardSql, table: string, column: string): boolean {
  const rows = sql.exec(`PRAGMA table_info(${table})`).toArray();
  return rows.some((row) => row["name"] === column);
}

let fallbackIdCounter = 0;

function generateId(prefix: string, nowMs: number): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}:${crypto.randomUUID()}`;
  }
  fallbackIdCounter += 1;
  return `${prefix}:${nowMs}:${fallbackIdCounter}`;
}

export const EMPTY_CLAIMED_BY_RIGHT: ClaimedByRight = {
  callKeys: [],
  outboxIds: [],
};

export const EMPTY_RIGHT_SLICE: RightShardSlice = {
  calls: [],
  memos: [],
  outbox: [],
  outboxNextVersion: null,
  socketEvents: [],
};

export class DurabilityShard<TSplitPoint = Uint8Array> {
  private readonly selfId: string;
  private readonly storage: DurabilityShardStorage;
  private readonly scheduler: DurabilityAlarmScheduler | undefined;
  private readonly pruneUserData: ((ctx: ShardPartitionContext<TSplitPoint>) => void) | undefined;
  private readonly partition: DurabilityShardPartitionHooks<TSplitPoint>;
  private readonly reconcileAlarmsHook:
    | ((ctx: ShardPartitionContext<TSplitPoint>) => ReadonlyArray<ReconciledShardAlarm>)
    | undefined;
  private readonly now: () => number;

  constructor(config: DurabilityShardConfig<TSplitPoint>) {
    this.selfId = config.selfId;
    this.storage = config.storage;
    this.scheduler = config.scheduler;
    this.pruneUserData = config.pruneUserData;
    this.partition = config.partition ?? {};
    this.reconcileAlarmsHook = config.reconcileAlarms;
    this.now = config.now ?? (() => Date.now());
    this.ensureMetaTable();
  }

  private ensureMetaTable(): void {
    // Read-only fast path so cold read wakes never take a SQLite write lock or touch WAL.
    const tableExists =
      this.storage.sql
        .exec(
          "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'durability_shard_meta' LIMIT 1",
        )
        .toArray().length > 0;
    if (tableExists) {
      const hasRow =
        this.storage.sql.exec("SELECT 1 FROM durability_shard_meta WHERE id = 1 LIMIT 1").toArray()
          .length > 0;
      if (hasRow) {
        return;
      }
    }
    this.storage.transactionSync(() => {
      this.storage.sql.exec(DURABILITY_SHARD_SCHEMA);
      this.storage.sql.exec(
        `INSERT OR IGNORE INTO durability_shard_meta (id, owner_do_id, status, split_id, settled_split_id)
         VALUES (1, ?, 'active', NULL, NULL)`,
        this.selfId,
      );
    });
  }

  /**
   * Returns true iff this DO booted from another DO's verbatim SQLite snapshot
   * (`durability_shard_meta.owner_do_id !== selfId`) and has not settled yet.
   */
  isUnsettledClone(): boolean {
    const rows = this.storage.sql
      .exec("SELECT owner_do_id FROM durability_shard_meta WHERE id = 1")
      .toArray();
    const first = rows[0];
    if (first === undefined) return false;
    return toString(first["owner_do_id"]) !== this.selfId;
  }

  /**
   * Current shard metadata snapshot (`ownerDoId`, `status`, `splitId`, `settledSplitId`).
   */
  meta(): {
    readonly ownerDoId: string;
    readonly status: "active" | "splitting";
    readonly splitId: string | null;
    readonly settledSplitId: string | null;
  } {
    const row = this.storage.sql
      .exec(
        "SELECT owner_do_id, status, split_id, settled_split_id FROM durability_shard_meta WHERE id = 1",
      )
      .one();
    return {
      ownerDoId: toString(row["owner_do_id"], this.selfId),
      status: row["status"] === "splitting" ? "splitting" : "active",
      splitId: toNullableString(row["split_id"]),
      settledSplitId: toNullableString(row["settled_split_id"]),
    };
  }

  /**
   * Clone-safe `alarm()` wrapper around `DurabilityScheduler.alarm()`.
   * Returns `false` (and clears the inherited physical alarm) when invoked on an
   * unsettled SQLite snapshot clone so cloned jobs/alarms NEVER execute on `R`.
   */
  async alarm(info?: unknown): Promise<boolean> {
    if (this.isUnsettledClone()) {
      if (this.storage.deleteAlarm !== undefined) {
        await this.storage.deleteAlarm();
      }
      return false;
    }
    if (this.scheduler !== undefined) {
      await this.scheduler.alarm(info);
    }
    return true;
  }

  /**
   * Phase 1 on L: stamps `owner_do_id = selfId`, `status = 'splitting'`, `split_id`.
   * Call before snapshotting SQLite so any clone booting as R immediately triggers
   * `isUnsettledClone() === true`.
   */
  beginSplit(splitId: string): void {
    if (this.isUnsettledClone()) return;
    this.storage.transactionSync(() => {
      this.storage.sql.exec(
        `UPDATE durability_shard_meta
         SET owner_do_id = ?, status = 'splitting', split_id = ?
         WHERE id = 1`,
        this.selfId,
        splitId,
      );
    });
  }

  /**
   * Abort an in-flight split on L cleanly without losing any Durability rows.
   */
  abortSplit(splitId?: string): void {
    if (this.isUnsettledClone()) return;
    this.storage.transactionSync(() => {
      if (splitId !== undefined) {
        this.storage.sql.exec(
          `UPDATE durability_shard_meta
           SET status = 'active', split_id = NULL
           WHERE id = 1 AND split_id = ?`,
          splitId,
        );
      } else {
        this.storage.sql.exec(
          `UPDATE durability_shard_meta
           SET status = 'active', split_id = NULL
           WHERE id = 1`,
        );
      }
    });
  }

  /**
   * Logical-copy Phase 2a on L: exports every Durability row classified as `"right"`
   * (plus its owning memos and the `durability_outbox_seq` version floor) without
   * mutating L yet.
   */
  exportRightSlice(opts: {
    readonly splitId: string;
    readonly splitPoint: TSplitPoint;
  }): RightShardSlice {
    if (this.isUnsettledClone()) {
      return {
        calls: [],
        memos: [],
        outbox: [],
        outboxNextVersion: null,
        socketEvents: [],
      };
    }
    return this.storage.transactionSync(() => {
      const sql = this.storage.sql;
      const tables = existingTables(sql);
      const ctx: ShardPartitionContext<TSplitPoint> = {
        side: "right",
        phase: "export",
        splitId: opts.splitId,
        splitPoint: opts.splitPoint,
        sql,
      };

      const exportedCalls: ExportedCallRow[] = [];
      const exportedMemos: ExportedMemoRow[] = [];
      const hasMemos = tables.has("durability_memos");

      if (tables.has("durability_calls")) {
        const hasChannel = tableHasColumn(sql, "durability_calls", "channel");
        const rows = sql.exec("SELECT * FROM durability_calls").toArray();
        for (const row of rows) {
          const parsed = parseCallRow(row, hasChannel);
          const decision = this.partition.calls?.(parsed.view, ctx) ?? "drop";
          if (decision === "right") {
            exportedCalls.push(parsed.raw);
            if (hasMemos) {
              const owner = tableOwner("durability_calls", parsed.raw.channel);
              const memoRows = sql
                .exec(
                  `SELECT owner, key, generation_id, memo_key, result
                   FROM durability_memos
                   WHERE owner = ? AND key = ? AND generation_id = ?`,
                  owner,
                  parsed.raw.id,
                  parsed.raw.generationId,
                )
                .toArray();
              for (const m of memoRows) {
                exportedMemos.push({
                  owner: toString(m["owner"]),
                  key: toString(m["key"]),
                  generationId: toString(m["generation_id"]),
                  memoKey: toString(m["memo_key"]),
                  resultText: toString(m["result"]),
                });
              }
            }
          }
        }
      }

      const exportedOutbox: ExportedOutboxRow[] = [];
      let outboxNextVersion: number | null = null;
      if (tables.has("durability_outbox")) {
        const rows = sql.exec("SELECT * FROM durability_outbox").toArray();
        for (const row of rows) {
          const parsed = parseOutboxRow(row);
          const decision = this.partition.outbox?.(parsed.view, ctx) ?? "drop";
          if (decision === "right") {
            exportedOutbox.push(parsed.raw);
            if (hasMemos) {
              const owner = tableOwner("durability_outbox", parsed.raw.channel);
              const memoRows = sql
                .exec(
                  `SELECT owner, key, generation_id, memo_key, result
                   FROM durability_memos
                   WHERE owner = ? AND key = ? AND generation_id = ?`,
                  owner,
                  parsed.raw.id,
                  parsed.raw.generationId,
                )
                .toArray();
              for (const m of memoRows) {
                exportedMemos.push({
                  owner: toString(m["owner"]),
                  key: toString(m["key"]),
                  generationId: toString(m["generation_id"]),
                  memoKey: toString(m["memo_key"]),
                  resultText: toString(m["result"]),
                });
              }
            }
          }
        }
      }
      if (tables.has("durability_outbox_seq")) {
        const seqRows = sql
          .exec("SELECT next_version FROM durability_outbox_seq WHERE id = 1")
          .toArray();
        const first = seqRows[0];
        if (first !== undefined) {
          outboxNextVersion = toNullableNumber(first["next_version"]);
        }
      }

      const exportedSocketEvents: ExportedSocketEventRow[] = [];
      if (tables.has("durability_socket_events")) {
        const hasChannel = tableHasColumn(sql, "durability_socket_events", "channel");
        const rows = sql.exec("SELECT * FROM durability_socket_events").toArray();
        for (const row of rows) {
          const parsed = parseSocketEventRow(row, hasChannel);
          const decision = this.partition.socketEvents?.(parsed.view, ctx) ?? "drop";
          if (decision === "right") {
            exportedSocketEvents.push(parsed.raw);
          }
        }
      }

      return {
        calls: exportedCalls,
        memos: exportedMemos,
        outbox: exportedOutbox,
        outboxNextVersion,
        socketEvents: exportedSocketEvents,
      };
    });
  }

  /**
   * Snapshot-clone Phase 2b on R: atomically prunes user data, partitions cloned
   * `durability_*` rows via user closures, re-derives alarms from surviving user data,
   * stamps `owner_do_id = selfId`, and reconciles R's physical DO alarm.
   *
   * Idempotent: repeated calls with the same `splitId` return `alreadySettled: true`.
   */
  /**
   * Synchronous SQLite-only portion of `settleRight()`, usable inside runtime-agnostic
   * SQLite unit tests or callers that reconcile the physical alarm separately.
   */
  settleRightSync(opts: { readonly splitId: string; readonly splitPoint: TSplitPoint }): {
    readonly settled: boolean;
    readonly alreadySettled: boolean;
    readonly claimedByRight: ClaimedByRight;
  } {
    return this.storage.transactionSync(
      (): {
        readonly settled: boolean;
        readonly alreadySettled: boolean;
        readonly claimedByRight: ClaimedByRight;
      } => {
        const current = this.meta();
        if (current.ownerDoId === this.selfId && current.settledSplitId === opts.splitId) {
          return {
            settled: true,
            alreadySettled: true,
            claimedByRight: this.collectOwnedClaimKeys(),
          };
        }

        const sql = this.storage.sql;
        const ctx: ShardPartitionContext<TSplitPoint> = {
          side: "right",
          phase: "settle",
          splitId: opts.splitId,
          splitPoint: opts.splitPoint,
          sql,
        };

        // Prune user data first so partition and alarm closures query only R's surviving rows.
        this.pruneUserData?.(ctx);

        // Partition cloned durability_* tables and capture the exact rows R claimed.
        const claimedByRight = this.partitionLocalTables(ctx, null);

        // Re-derive named alarms from surviving user tables before releasing the clone fence.
        this.applyReconciledAlarms(ctx);

        // Flip owner_do_id to selfId last so an aborted transaction leaves the clone fenced.
        sql.exec(
          `UPDATE durability_shard_meta
           SET owner_do_id = ?, status = 'active', split_id = NULL, settled_split_id = ?
           WHERE id = 1`,
          this.selfId,
          opts.splitId,
        );

        return { settled: true, alreadySettled: false, claimedByRight };
      },
    );
  }

  async settleRight(opts: {
    readonly splitId: string;
    readonly splitPoint: TSplitPoint;
  }): Promise<SettleRightResult> {
    const outcome = this.settleRightSync(opts);
    const nextAlarmAt = await this.reconcilePhysicalAlarm();
    return {
      settled: outcome.settled,
      alreadySettled: outcome.alreadySettled,
      claimedByRight: outcome.claimedByRight,
      nextAlarmAt,
    };
  }

  /**
   * Logical-copy Phase 2b on R: imports the exported right slice from L, runs
   * `reconcileAlarms` against R's user SQLite, stamps `owner_do_id = selfId`,
   * and reconciles R's physical DO alarm. Idempotent on `splitId`.
   */
  async importRightSlice(opts: {
    readonly splitId: string;
    readonly splitPoint: TSplitPoint;
    readonly slice: RightShardSlice;
  }): Promise<SettleRightResult> {
    if (this.isUnsettledClone()) {
      return {
        settled: false,
        alreadySettled: false,
        claimedByRight: EMPTY_CLAIMED_BY_RIGHT,
        nextAlarmAt: null,
      };
    }
    const outcome = this.storage.transactionSync(
      (): {
        readonly settled: boolean;
        readonly alreadySettled: boolean;
        readonly claimedByRight: ClaimedByRight;
      } => {
        const current = this.meta();
        if (current.ownerDoId === this.selfId && current.settledSplitId === opts.splitId) {
          return {
            settled: true,
            alreadySettled: true,
            claimedByRight: this.collectOwnedClaimKeys(),
          };
        }

        const sql = this.storage.sql;
        const tables = existingTables(sql);
        const callKeys: ClaimedCallKey[] = [];
        const outboxIds: string[] = [];

        if (tables.has("durability_calls") && opts.slice.calls.length > 0) {
          const hasChannel = tableHasColumn(sql, "durability_calls", "channel");
          for (const row of opts.slice.calls) {
            if (hasChannel) {
              sql.exec(
                `INSERT OR IGNORE INTO durability_calls
                   (id, operation, payload, status, result, attempt, next_attempt_at,
                    last_error, last_error_name, completed_at, generation_id, created_at, channel)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                row.id,
                row.operation,
                row.payloadText,
                row.status,
                row.resultText,
                row.attempt,
                row.nextAttemptAt,
                row.lastError,
                row.lastErrorName,
                row.completedAt,
                row.generationId,
                row.createdAt,
                row.channel,
              );
            } else {
              sql.exec(
                `INSERT OR IGNORE INTO durability_calls
                   (id, operation, payload, status, result, attempt, next_attempt_at,
                    last_error, last_error_name, completed_at, generation_id, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                row.id,
                row.operation,
                row.payloadText,
                row.status,
                row.resultText,
                row.attempt,
                row.nextAttemptAt,
                row.lastError,
                row.lastErrorName,
                row.completedAt,
                row.generationId,
                row.createdAt,
              );
            }
            callKeys.push({ channel: row.channel, id: row.id });
          }
        }

        if (tables.has("durability_memos") && opts.slice.memos.length > 0) {
          for (const memo of opts.slice.memos) {
            sql.exec(
              `INSERT OR IGNORE INTO durability_memos (owner, key, generation_id, memo_key, result)
               VALUES (?, ?, ?, ?, ?)`,
              memo.owner,
              memo.key,
              memo.generationId,
              memo.memoKey,
              memo.resultText,
            );
          }
        }

        if (tables.has("durability_outbox") && opts.slice.outbox.length > 0) {
          for (const row of opts.slice.outbox) {
            sql.exec(
              `INSERT OR IGNORE INTO durability_outbox
                 (id, channel, entry_key, version, payload, status, attempt,
                  next_attempt_at, last_error, last_error_name, created_at, generation_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
              row.id,
              row.channel,
              row.entryKey,
              row.version,
              row.payloadText,
              row.status,
              row.attempt,
              row.nextAttemptAt,
              row.lastError,
              row.lastErrorName,
              row.createdAt,
              row.generationId,
            );
            outboxIds.push(row.id);
          }
        }

        if (tables.has("durability_outbox_seq") && opts.slice.outboxNextVersion !== null) {
          sql.exec(
            `INSERT INTO durability_outbox_seq (id, next_version) VALUES (1, ?)
             ON CONFLICT(id) DO UPDATE SET next_version = MAX(next_version, excluded.next_version)`,
            opts.slice.outboxNextVersion,
          );
        }

        if (tables.has("durability_socket_events") && opts.slice.socketEvents.length > 0) {
          const hasChannel = tableHasColumn(sql, "durability_socket_events", "channel");
          for (const ev of opts.slice.socketEvents) {
            if (hasChannel) {
              sql.exec(
                `INSERT OR IGNORE INTO durability_socket_events (channel, seq, name, payload, created_at)
                 VALUES (?, ?, ?, ?, ?)`,
                ev.channel,
                ev.seq,
                ev.name,
                ev.payloadText,
                ev.createdAt,
              );
            } else {
              sql.exec(
                `INSERT OR IGNORE INTO durability_socket_events (seq, name, payload, created_at)
                 VALUES (?, ?, ?, ?)`,
                ev.seq,
                ev.name,
                ev.payloadText,
                ev.createdAt,
              );
            }
          }
        }

        const ctx: ShardPartitionContext<TSplitPoint> = {
          side: "right",
          phase: "settle",
          splitId: opts.splitId,
          splitPoint: opts.splitPoint,
          sql,
        };
        this.applyReconciledAlarms(ctx);

        sql.exec(
          `UPDATE durability_shard_meta
           SET owner_do_id = ?, status = 'active', split_id = NULL, settled_split_id = ?
           WHERE id = 1`,
          this.selfId,
          opts.splitId,
        );

        return {
          settled: true,
          alreadySettled: false,
          claimedByRight: { callKeys, outboxIds },
        };
      },
    );

    const nextAlarmAt = await this.reconcilePhysicalAlarm();
    return {
      settled: outcome.settled,
      alreadySettled: outcome.alreadySettled,
      claimedByRight: outcome.claimedByRight,
      nextAlarmAt,
    };
  }

  /**
   * Phase 3 on L: atomically prunes user data, deletes every call/memo/outbox row
   * claimed by R (`claimedByRight`) plus any row classified as `"right"` / `"drop"`,
   * re-derives L's alarms from L's surviving user data, clears splitting state, and
   * reconciles L's physical DO alarm.
   */
  async commitLeft(opts: {
    readonly splitId: string;
    readonly splitPoint: TSplitPoint;
    readonly claimedByRight?: ClaimedByRight;
  }): Promise<CommitLeftResult> {
    if (this.isUnsettledClone()) {
      return { committed: false, nextAlarmAt: null };
    }
    const committed = this.storage.transactionSync((): boolean => {
      const sql = this.storage.sql;
      const ctx: ShardPartitionContext<TSplitPoint> = {
        side: "left",
        phase: "settle",
        splitId: opts.splitId,
        splitPoint: opts.splitPoint,
        sql,
      };

      // Prune L's user data first so partition and alarm closures query only L's surviving rows.
      this.pruneUserData?.(ctx);

      // Drop every row claimed by R deterministically, plus any remaining non-left rows.
      this.partitionLocalTables(ctx, opts.claimedByRight ?? EMPTY_CLAIMED_BY_RIGHT);

      // Re-derive L's named alarms from surviving user tables after cutover.
      this.applyReconciledAlarms(ctx);

      // Clear in-flight splitting metadata once all state transitions have succeeded.
      sql.exec(
        `UPDATE durability_shard_meta
         SET status = 'active', split_id = NULL
         WHERE id = 1`,
      );
      return true;
    });

    const nextAlarmAt = await this.reconcilePhysicalAlarm();
    return { committed, nextAlarmAt };
  }

  /**
   * Reconciles the Durable Object's physical alarm with the earliest surviving
   * pending `next_attempt_at` across `durability_calls`, `durability_alarms`, and
   * `durability_outbox`. Deletes the physical alarm when nothing is pending.
   */
  async reconcilePhysicalAlarm(): Promise<number | null> {
    const earliest = this.earliestPendingAttemptAt();
    if (earliest === null) {
      if (this.storage.deleteAlarm !== undefined) {
        await this.storage.deleteAlarm();
      }
      return null;
    }
    const target = Math.max(this.now(), earliest);
    if (this.storage.setAlarm !== undefined) {
      await this.storage.setAlarm(target);
    }
    return target;
  }

  private earliestPendingAttemptAt(): number | null {
    const sql = this.storage.sql;
    const tables = existingTables(sql);
    let earliest: number | null = null;

    const consider = (table: string): void => {
      const row = sql
        .exec(`SELECT MIN(next_attempt_at) AS next_at FROM ${table} WHERE status = 'pending'`)
        .one();
      const candidate = toNullableNumber(row["next_at"]);
      if (candidate !== null && (earliest === null || candidate < earliest)) {
        earliest = candidate;
      }
    };

    if (tables.has("durability_calls")) consider("durability_calls");
    if (tables.has("durability_alarms")) consider("durability_alarms");
    if (tables.has("durability_outbox")) consider("durability_outbox");
    return earliest;
  }

  private collectOwnedClaimKeys(): ClaimedByRight {
    const sql = this.storage.sql;
    const tables = existingTables(sql);
    const callKeys: ClaimedCallKey[] = [];
    const outboxIds: string[] = [];

    if (tables.has("durability_calls")) {
      const hasChannel = tableHasColumn(sql, "durability_calls", "channel");
      const rows = sql
        .exec(
          hasChannel
            ? "SELECT channel, id FROM durability_calls"
            : "SELECT id FROM durability_calls",
        )
        .toArray();
      for (const row of rows) {
        const channel = hasChannel ? toString(row["channel"], DEFAULT_CHANNEL) : DEFAULT_CHANNEL;
        callKeys.push({ channel, id: toString(row["id"]) });
      }
    }

    if (tables.has("durability_outbox")) {
      const rows = sql.exec("SELECT id FROM durability_outbox").toArray();
      for (const row of rows) {
        outboxIds.push(toString(row["id"]));
      }
    }

    return { callKeys, outboxIds };
  }

  private partitionLocalTables(
    ctx: ShardPartitionContext<TSplitPoint>,
    claimedByRight: ClaimedByRight | null,
  ): ClaimedByRight {
    const sql = ctx.sql;
    const tables = existingTables(sql);
    const hasMemos = tables.has("durability_memos");
    const claimedCallSet = new Set<string>(
      claimedByRight !== null
        ? claimedByRight.callKeys.map((entry) => callKeyToken(entry.channel, entry.id))
        : [],
    );
    const claimedOutboxSet = new Set<string>(
      claimedByRight !== null ? claimedByRight.outboxIds : [],
    );

    const keptCallKeys: ClaimedCallKey[] = [];
    const keptOutboxIds: string[] = [];

    // 1. durability_calls + cascading durability_memos
    if (tables.has("durability_calls")) {
      const hasChannel = tableHasColumn(sql, "durability_calls", "channel");
      const rows = sql.exec("SELECT * FROM durability_calls").toArray();
      for (const row of rows) {
        const parsed = parseCallRow(row, hasChannel);
        const token = callKeyToken(parsed.raw.channel, parsed.raw.id);
        let keep: boolean;
        if (ctx.side === "left" && claimedCallSet.has(token)) {
          // Deterministic handoff: R already owns this call.
          keep = false;
        } else {
          const decision =
            this.partition.calls?.(parsed.view, ctx) ?? (ctx.side === "left" ? "left" : "drop");
          keep = decision === ctx.side;
        }

        if (keep) {
          keptCallKeys.push({ channel: parsed.raw.channel, id: parsed.raw.id });
        } else {
          if (hasChannel) {
            sql.exec(
              "DELETE FROM durability_calls WHERE channel = ? AND id = ?",
              parsed.raw.channel,
              parsed.raw.id,
            );
          } else {
            sql.exec("DELETE FROM durability_calls WHERE id = ?", parsed.raw.id);
          }
          if (hasMemos) {
            sql.exec(
              "DELETE FROM durability_memos WHERE owner = ? AND key = ?",
              tableOwner("durability_calls", parsed.raw.channel),
              parsed.raw.id,
            );
          }
        }
      }
    }

    // 2. durability_alarms + cascading durability_memos
    if (tables.has("durability_alarms")) {
      const hasChannel = tableHasColumn(sql, "durability_alarms", "channel");
      const rows = sql.exec("SELECT * FROM durability_alarms").toArray();
      for (const row of rows) {
        const parsed = parseAlarmRow(row, hasChannel);
        const decision: ShardAlarmDecision =
          this.partition.alarms?.(parsed, ctx) ??
          (ctx.side === "left" ? { action: "keep" } : { action: "drop" });
        if (decision.action === "drop") {
          deleteNamedAlarm(sql, hasChannel, hasMemos, parsed.channel, parsed.name);
        } else if (decision.action === "reschedule") {
          const at = Math.max(0, Math.floor(decision.at));
          upsertNamedAlarm(sql, hasChannel, parsed.channel, parsed.name, at, this.now());
        }
      }
    }

    // 3. durability_outbox + cascading durability_memos
    if (tables.has("durability_outbox")) {
      const rows = sql.exec("SELECT * FROM durability_outbox").toArray();
      for (const row of rows) {
        const parsed = parseOutboxRow(row);
        let keep: boolean;
        if (ctx.side === "left" && claimedOutboxSet.has(parsed.raw.id)) {
          keep = false;
        } else {
          const decision =
            this.partition.outbox?.(parsed.view, ctx) ?? (ctx.side === "left" ? "left" : "drop");
          keep = decision === ctx.side;
        }

        if (keep) {
          keptOutboxIds.push(parsed.raw.id);
        } else {
          sql.exec("DELETE FROM durability_outbox WHERE id = ?", parsed.raw.id);
          if (hasMemos) {
            sql.exec(
              "DELETE FROM durability_memos WHERE owner = ? AND key = ?",
              tableOwner("durability_outbox", parsed.raw.channel),
              parsed.raw.id,
            );
          }
        }
      }
    }

    // 4. durability_socket_events
    if (tables.has("durability_socket_events")) {
      const hasChannel = tableHasColumn(sql, "durability_socket_events", "channel");
      const rows = sql.exec("SELECT * FROM durability_socket_events").toArray();
      for (const row of rows) {
        const parsed = parseSocketEventRow(row, hasChannel);
        const decision =
          this.partition.socketEvents?.(parsed.view, ctx) ??
          (ctx.side === "left" ? "left" : "drop");
        if (decision !== ctx.side) {
          if (hasChannel) {
            sql.exec(
              "DELETE FROM durability_socket_events WHERE channel = ? AND seq = ?",
              parsed.raw.channel,
              parsed.raw.seq,
            );
          } else {
            sql.exec("DELETE FROM durability_socket_events WHERE seq = ?", parsed.raw.seq);
          }
        }
      }
    }

    return { callKeys: keptCallKeys, outboxIds: keptOutboxIds };
  }

  private applyReconciledAlarms(ctx: ShardPartitionContext<TSplitPoint>): void {
    if (this.reconcileAlarmsHook === undefined) return;
    const sql = ctx.sql;
    const tables = existingTables(sql);
    if (!tables.has("durability_alarms")) return;

    const hasChannel = tableHasColumn(sql, "durability_alarms", "channel");
    const hasMemos = tables.has("durability_memos");
    const reconciled = this.reconcileAlarmsHook(ctx);
    const nowMs = this.now();

    for (const entry of reconciled) {
      const channel = entry.channel ?? DEFAULT_CHANNEL;
      if (entry.at === null) {
        deleteNamedAlarm(sql, hasChannel, hasMemos, channel, entry.name);
      } else {
        const at = Math.max(0, Math.floor(entry.at));
        upsertNamedAlarm(sql, hasChannel, channel, entry.name, at, nowMs);
      }
    }
  }
}

function deleteNamedAlarm(
  sql: DurabilityShardSql,
  hasChannel: boolean,
  hasMemos: boolean,
  channel: string,
  name: string,
): void {
  if (hasChannel) {
    sql.exec("DELETE FROM durability_alarms WHERE channel = ? AND name = ?", channel, name);
  } else {
    sql.exec("DELETE FROM durability_alarms WHERE name = ?", name);
  }
  if (hasMemos) {
    sql.exec(
      "DELETE FROM durability_memos WHERE owner = ? AND key = ?",
      tableOwner("durability_alarms", channel),
      name,
    );
  }
}

function upsertNamedAlarm(
  sql: DurabilityShardSql,
  hasChannel: boolean,
  channel: string,
  name: string,
  scheduledAt: number,
  nowMs: number,
): void {
  const generationId = generateId("shard-alarm", nowMs);
  if (hasChannel) {
    sql.exec(
      `INSERT INTO durability_alarms
         (name, channel, generation_id, status, scheduled_at,
          next_attempt_at, attempt, last_error, last_error_name, created_at)
       VALUES (?, ?, ?, 'pending', ?, ?, 0, NULL, NULL, ?)
       ON CONFLICT(channel, name) DO UPDATE SET
         generation_id = excluded.generation_id,
         status = 'pending',
         scheduled_at = excluded.scheduled_at,
         next_attempt_at = excluded.next_attempt_at,
         attempt = 0,
         last_error = NULL,
         last_error_name = NULL,
         created_at = excluded.created_at`,
      name,
      channel,
      generationId,
      scheduledAt,
      scheduledAt,
      nowMs,
    );
  } else {
    sql.exec(
      `INSERT INTO durability_alarms
         (name, generation_id, status, scheduled_at,
          next_attempt_at, attempt, last_error, last_error_name, created_at)
       VALUES (?, ?, 'pending', ?, ?, 0, NULL, NULL, ?)
       ON CONFLICT(name) DO UPDATE SET
         generation_id = excluded.generation_id,
         status = 'pending',
         scheduled_at = excluded.scheduled_at,
         next_attempt_at = excluded.next_attempt_at,
         attempt = 0,
         last_error = NULL,
         last_error_name = NULL,
         created_at = excluded.created_at`,
      name,
      generationId,
      scheduledAt,
      scheduledAt,
      nowMs,
    );
  }
}

function parseCallRow(
  row: Record<string, unknown>,
  hasChannel: boolean,
): { readonly view: PartitionableCall; readonly raw: ExportedCallRow } {
  const channel = hasChannel ? toString(row["channel"], DEFAULT_CHANNEL) : DEFAULT_CHANNEL;
  const id = toString(row["id"]);
  const operation = toString(row["operation"]);
  const payloadText = toString(row["payload"]);
  const status = toCallStatus(row["status"]);
  const attempt = toNumber(row["attempt"]);
  const nextAttemptAt = toNumber(row["next_attempt_at"]);
  const generationId = toString(row["generation_id"], `legacy:${id}`);
  const createdAt = toNumber(row["created_at"]);
  return {
    view: {
      channel,
      id,
      operation,
      payload: safeJsonParse(payloadText),
      status,
      attempt,
      nextAttemptAt,
      generationId,
      createdAt,
    },
    raw: {
      channel,
      id,
      operation,
      payloadText,
      status,
      resultText: toNullableString(row["result"]),
      attempt,
      nextAttemptAt,
      lastError: toNullableString(row["last_error"]),
      lastErrorName: toNullableString(row["last_error_name"]),
      completedAt: toNullableNumber(row["completed_at"]),
      generationId,
      createdAt,
    },
  };
}

function parseAlarmRow(row: Record<string, unknown>, hasChannel: boolean): PartitionableAlarm {
  return {
    channel: hasChannel ? toString(row["channel"], DEFAULT_CHANNEL) : DEFAULT_CHANNEL,
    name: toString(row["name"]),
    status: toAlarmStatus(row["status"]),
    scheduledAt: toNumber(row["scheduled_at"]),
    nextAttemptAt: toNumber(row["next_attempt_at"]),
    attempt: toNumber(row["attempt"]),
    generationId: toString(row["generation_id"]),
    createdAt: toNumber(row["created_at"]),
  };
}

function parseOutboxRow(row: Record<string, unknown>): {
  readonly view: PartitionableOutboxEntry;
  readonly raw: ExportedOutboxRow;
} {
  const id = toString(row["id"]);
  const channel = toString(row["channel"], DEFAULT_CHANNEL);
  const entryKey = toString(row["entry_key"]);
  const version = toNumber(row["version"]);
  const payloadText = toString(row["payload"]);
  const attempt = toNumber(row["attempt"]);
  const nextAttemptAt = toNumber(row["next_attempt_at"]);
  const generationId = toString(row["generation_id"]);
  const createdAt = toNumber(row["created_at"]);
  return {
    view: {
      id,
      channel,
      entryKey,
      version,
      payload: safeJsonParse(payloadText),
      status: "pending",
      attempt,
      nextAttemptAt,
      generationId,
      createdAt,
    },
    raw: {
      id,
      channel,
      entryKey,
      version,
      payloadText,
      status: "pending",
      attempt,
      nextAttemptAt,
      lastError: toNullableString(row["last_error"]),
      lastErrorName: toNullableString(row["last_error_name"]),
      createdAt,
      generationId,
    },
  };
}

function parseSocketEventRow(
  row: Record<string, unknown>,
  hasChannel: boolean,
): {
  readonly view: PartitionableSocketEvent;
  readonly raw: ExportedSocketEventRow;
} {
  const channel = hasChannel ? toString(row["channel"], DEFAULT_CHANNEL) : DEFAULT_CHANNEL;
  const seq = toNumber(row["seq"]);
  const name = toString(row["name"]);
  const payloadText = toString(row["payload"]);
  const createdAt = toNumber(row["created_at"]);
  return {
    view: {
      channel,
      seq,
      name,
      payload: safeJsonParse(payloadText),
      createdAt,
    },
    raw: {
      channel,
      seq,
      name,
      payloadText,
      createdAt,
    },
  };
}
