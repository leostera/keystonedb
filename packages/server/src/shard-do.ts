// Cloudflare Durable Object wrapping KeystoneShardCore (1 DO per file).
// Uses Durability for alarm-backed splits, at-least-once router notices, and load telemetry.

import {
  ColocationDepth,
  Cursor,
  DEFAULT_BLOB_PENDING_TTL_MS,
  DEFAULT_BLOB_RETIRE_GRACE_MS,
  DEFAULT_BLOB_THRESHOLD_BYTES,
  DEFAULT_SHARD_CONFIG,
  KEYSTONE_TRACE,
  EncodedValue,
  fromWireSplitCopyPayload,
  fromWireTxCheck,
  fromWireTxOp,
  Jurisdiction,
  LamportVersion,
  OrderedTerm,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  sha256Hex,
  toWireCountRangeResult,
  toWireDropShardResult,
  toWireGetResult,
  toWireMergeNotice,
  toWireOutboxEntry,
  toWirePutResult,
  toWireRmRangeResult,
  toWireRmResult,
  toWireScanPageResult,
  toWireShardMeta,
  toWireShardStatsReport,
  toWireSplitCopyPayload,
  toWireSplitNotice,
  toWireTxResult,
  type CoreTxCheck,
  type CoreTxOp,
  type KeystoneShardConfig,
  type KeystoneSqlStorage,
  type OutboxEntry,
  type OverloadReason,
  type ScanDirection,
  type ShardGetResult,
  type ShardPutResult,
  type ShardRmResult,
  type ShardScanPageResult,
  type ShardStatsReport,
  type ShardStatus,
  type ShardTxResult,
  type SplitCopyPayload,
  type SplitTrigger,
  type WireBatchPutEntry,
  type WireBatchRmEntry,
  type WireCountRangeResult,
  type WireDropShardResult,
  type WireGetResult,
  type WireMergeNotice,
  type WireOutboxEntry,
  type WireOverloadedResult,
  type WirePutResult,
  type WireRmRangeResult,
  type WireRmResult,
  type WireScanPageResult,
  type WireShardMeta,
  type WireShardStatsReport,
  type WireSplitCopyPayload,
  type WireSplitNotice,
  type WireTxCheck,
  type WireTxOp,
  type WireTxResult,
} from "@keystonedb/shared";
import { DurableObject } from "cloudflare:workers";
import {
  Durability,
  DurabilityAlarms,
  DurabilityScheduler,
  type DurableCall,
  DuplicateDurableCallError,
  DuplicateDurablePayloadError,
} from "durability";
import { DurabilityRouting } from "durability/routing";
import type { KeystoneMigrationStorage, DurabilityMigrationResult } from "./migrations.js";
import { KeystoneOutboxDrainerDO } from "./drainer-do.js";
import { KeystoneRouterCore } from "./router-core.js";
import {
  DurabilityShard,
  EMPTY_CLAIMED_BY_RIGHT,
  type ClaimedByRight,
  type RightShardSlice,
} from "./durability-shard.js";
import { KeystoneShardCore, type CoreBatchPutItem, type CoreBatchRmItem } from "./shard-core.js";
import { ShardLoadTracker } from "./shard-load.js";
import { ShardWatchHub, WATCH_SOCKET_TAG } from "./watch-hub.js";

export interface KeystoneRouterRpcStub {
  applyNotice(
    notice: WireSplitNotice,
    table?: string,
    jurisdiction?: string | null,
  ): Promise<boolean>;
  applyMergeNotice(
    notice: WireMergeNotice,
    table?: string,
    jurisdiction?: string | null,
  ): Promise<boolean>;
  reportStats(
    report: WireShardStatsReport,
    table?: string,
    jurisdiction?: string | null,
  ): Promise<boolean>;
}

export interface KeystoneOutboxDrainerRpcStub {
  notifyPending(table: string, jurisdiction?: string | null): Promise<boolean>;
}

export interface KeystoneShardEnv {
  readonly KEYSTONE_SHARD: DurableObjectNamespace<KeystoneShardDO>;
  readonly KEYSTONE_ROUTER: DurableObjectNamespace<
    KeystoneRouterRpcStub & Rpc.DurableObjectBranded
  >;
  readonly KEYSTONE_OUTBOX_DRAINER?: DurableObjectNamespace<
    KeystoneOutboxDrainerRpcStub & Rpc.DurableObjectBranded
  >;
  readonly KEYSTONE_BLOBS?: R2Bucket;
  readonly KEYSTONE_BLOB_THRESHOLD_BYTES?: string;
  readonly KEYSTONE_BLOB_RETIRE_GRACE_MS?: string;
  readonly KEYSTONE_BLOB_PENDING_TTL_MS?: string;
  readonly KEYSTONE_SPLIT_THRESHOLD?: string;
  readonly KEYSTONE_SPLIT_BYTES?: string;
  readonly KEYSTONE_MAX_BYTES?: string;
  readonly KEYSTONE_MAX_RPS?: string;
  readonly KEYSTONE_SPLIT_COOLDOWN_MS?: string;
  readonly KEYSTONE_MAX_LATENESS_MS?: string;
  readonly KEYSTONE_RPS_WINDOW_SECONDS?: string;
  readonly KEYSTONE_MAX_OUTBOX_ROWS?: string;
  readonly KEYSTONE_WATCH_LOG_MAX_ROWS?: string;
  readonly KEYSTONE_TTL_REAP_BATCH_SIZE?: string;
  readonly KEYSTONE_TTL_ALARM_COALESCE_MS?: string;
}

interface SnapshotCapableStorage {
  snapshot?: () => Promise<unknown>;
  onNextSessionRestore?: (snapshot: unknown) => Promise<void>;
}

interface SplitJobPayload {
  readonly sourceShardId: string;
  readonly table: string;
  readonly trigger: SplitTrigger;
  readonly jurisdiction?: string | null;
  readonly expectedEpoch?: number;
}

interface SerializedStatsReport {
  readonly shardId: string;
  readonly loHex: string;
  readonly hiHex: string | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: number;
  readonly seq: number;
  readonly updatedAtMs: number;
}

interface NotifyRouterPayload {
  readonly sourceShardId: string;
  readonly table: string;
  readonly jurisdiction?: string | null;
  readonly splitKeyHex: string;
  readonly rightShardId: string;
  readonly leftStats?: SerializedStatsReport;
  readonly rightStats?: SerializedStatsReport;
}

interface NotifyRouterMergePayload {
  readonly sourceShardId: string;
  readonly table: string;
  readonly jurisdiction?: string | null;
  readonly retiredShardId: string;
  readonly mergedKeyHex: string;
  readonly newHiHex: string | null;
  readonly leftStats?: SerializedStatsReport;
}

const DEFAULT_ROOT_NAME = "keystone:root";
const OVERLOAD_RETRY_BASE_MS = 500;
const OVERLOAD_RETRY_JITTER_MS = 500;
const MIN_SPLIT_ROWS = 2;
const STATS_REPORT_INTERVAL_MS = 5_000;
const STATS_REPORT_DELTA_OPS = 32;
const OUTBOX_DRAINER_NOTIFY_INTERVAL_MS = 1_000;
const SPLIT_RECOVERY_ALARM_MS = 1_000;
const WATCH_LOG_GRACE_MS = 5 * 60_000;
const ROOT_NAME_PREFIX = `${DEFAULT_ROOT_NAME}:`;

function serializeStatsReport(report: ShardStatsReport): SerializedStatsReport {
  return {
    shardId: report.shardId,
    loHex: report.lo.toHex(),
    hiHex: report.hi !== null ? report.hi.toHex() : null,
    status: report.status,
    rowCount: report.rowCount,
    liveBytes: report.liveBytes,
    rps: report.rps,
    epoch: report.epoch,
    seq: report.seq,
    updatedAtMs: report.updatedAtMs,
  };
}

function deserializeStatsReport(report: SerializedStatsReport): ShardStatsReport {
  return {
    shardId: ShardId.parse(report.shardId),
    lo: OrderedTerm.fromHex(report.loHex),
    hi: report.hiHex !== null ? OrderedTerm.fromHex(report.hiHex) : null,
    status: report.status,
    rowCount: report.rowCount,
    liveBytes: report.liveBytes,
    rps: report.rps,
    epoch: StatsEpoch.parse(report.epoch),
    seq: StatsSeq.parse(report.seq),
    updatedAtMs: report.updatedAtMs,
  };
}

function parsePositiveInt(raw: string | undefined, fallback: number, min = 1): number {
  if (raw === undefined) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= min ? parsed : fallback;
}

function parseOptionalInt(raw: string | undefined, min = 1): number | null {
  if (raw === undefined) return null;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= min ? parsed : null;
}

function resolveShardConfig(env: KeystoneShardEnv): KeystoneShardConfig {
  const splitBytes = parsePositiveInt(env.KEYSTONE_SPLIT_BYTES, DEFAULT_SHARD_CONFIG.splitBytes);
  const maxBytes = Math.max(
    splitBytes,
    parsePositiveInt(env.KEYSTONE_MAX_BYTES, DEFAULT_SHARD_CONFIG.maxBytes),
  );
  return {
    splitBytes,
    maxBytes,
    maxRps: parsePositiveInt(env.KEYSTONE_MAX_RPS, DEFAULT_SHARD_CONFIG.maxRps),
    splitRows: parseOptionalInt(env.KEYSTONE_SPLIT_THRESHOLD, MIN_SPLIT_ROWS),
    splitCooldownMs: parsePositiveInt(
      env.KEYSTONE_SPLIT_COOLDOWN_MS,
      DEFAULT_SHARD_CONFIG.splitCooldownMs,
      0,
    ),
    maxLatenessMs: parsePositiveInt(
      env.KEYSTONE_MAX_LATENESS_MS,
      DEFAULT_SHARD_CONFIG.maxLatenessMs,
    ),
    rpsWindowSeconds: parsePositiveInt(
      env.KEYSTONE_RPS_WINDOW_SECONDS,
      DEFAULT_SHARD_CONFIG.rpsWindowSeconds,
    ),
    maxOutboxRows: parsePositiveInt(
      env.KEYSTONE_MAX_OUTBOX_ROWS,
      DEFAULT_SHARD_CONFIG.maxOutboxRows,
    ),
    watchLogMaxRows: parsePositiveInt(
      env.KEYSTONE_WATCH_LOG_MAX_ROWS,
      DEFAULT_SHARD_CONFIG.watchLogMaxRows,
    ),
    ttlReapBatchSize: parsePositiveInt(
      env.KEYSTONE_TTL_REAP_BATCH_SIZE,
      DEFAULT_SHARD_CONFIG.ttlReapBatchSize,
    ),
    ttlAlarmCoalesceMs: parsePositiveInt(
      env.KEYSTONE_TTL_ALARM_COALESCE_MS,
      DEFAULT_SHARD_CONFIG.ttlAlarmCoalesceMs,
      0,
    ),
  };
}

function retryAfterDelayMs(): number {
  return OVERLOAD_RETRY_BASE_MS + Math.floor(Math.random() * OVERLOAD_RETRY_JITTER_MS);
}

function overloadedResponse(reason: OverloadReason): WireOverloadedResult {
  return {
    ok: false,
    code: "OVERLOADED",
    reason,
    retryAfterMs: retryAfterDelayMs(),
  };
}

function asSnapshotStorage(storage: unknown): SnapshotCapableStorage {
  if (typeof storage !== "object" || storage === null) {
    return {};
  }
  const result: SnapshotCapableStorage = {};
  if ("snapshot" in storage && typeof storage.snapshot === "function") {
    const snapshotFn = storage.snapshot;
    result.snapshot = () => Promise.resolve(snapshotFn.call(storage));
  }
  if ("onNextSessionRestore" in storage && typeof storage.onNextSessionRestore === "function") {
    const restoreFn = storage.onNextSessionRestore;
    result.onNextSessionRestore = (snap: unknown) =>
      Promise.resolve(restoreFn.call(storage, snap)).then(() => undefined);
  }
  return result;
}

export class KeystoneShardDO extends DurableObject<KeystoneShardEnv> {
  static rootName(table: TableName | string): string {
    return KeystoneShardCore.rootName(table);
  }

  static migrate(
    storage: KeystoneMigrationStorage,
    target?: string | null,
  ): DurabilityMigrationResult {
    return KeystoneShardCore.migrate(storage, target);
  }

  private readonly core: KeystoneShardCore;
  private readonly config: KeystoneShardConfig;
  private readonly routing = new DurabilityRouting();
  private readonly load: ShardLoadTracker;
  private readonly scheduler: DurabilityScheduler;
  private readonly jobs: Durability<{
    split: (call: DurableCall<SplitJobPayload>) => Promise<boolean>;
    notifyRouter: (call: DurableCall<NotifyRouterPayload>) => Promise<boolean>;
    notifyRouterMerge: (call: DurableCall<NotifyRouterMergePayload>) => Promise<boolean>;
  }>;
  private readonly alarms: DurabilityAlarms<"reapTtl" | "recoverSplit" | "wakeDrainer" | "gcBlobs">;
  private readonly shard: DurabilityShard<OrderedTerm>;
  private readonly watchHub: ShardWatchHub;
  private readonly blobThresholdBytes: number | null;
  private readonly blobRetireGraceMs: number;
  private readonly blobPendingTtlMs: number;
  private scheduledTtlDeadlineMs: number | null = null;
  private scheduledBlobGcAtMs: number | null = null;
  private ttlReapInFlight = false;
  private recoverSplitInFlight = false;
  // Keep recording keystone_watch_log while sockets are connected or within WATCH_LOG_GRACE_MS
  // of a connect/disconnect so brief reconnects replay cleanly, while 0-watcher shards skip
  // watch_log writes completely.
  private watchActiveUntilMs = 0;
  private lastRpsSplitAt = Number.NEGATIVE_INFINITY;
  private lastStatsReportAt = 0;
  private lastDrainerNotifyAt = Number.NEGATIVE_INFINITY;
  private scheduledDrainerWakeAtMs: number | null = null;
  private dirtyOpsSinceReport = 0;
  // Fast RAM guard for oversized single-group colocated shards: avoids hitting SQLite or
  // durability_calls on repeated writes to the same unsplittable group; cleared as soon as
  // any write lands in a different group or a split runs.
  private knownSingleGroup: OrderedTerm | null = null;
  private activeSplit: Promise<{
    readonly notice: WireSplitNotice | null;
    readonly copyFailed: boolean;
  }> | null = null;
  private activeMerge: Promise<WireMergeNotice | null> | null = null;

  constructor(ctx: DurableObjectState, env: KeystoneShardEnv) {
    super(ctx, env);
    this.config = resolveShardConfig(env);
    this.blobThresholdBytes =
      env.KEYSTONE_BLOBS !== undefined
        ? parsePositiveInt(env.KEYSTONE_BLOB_THRESHOLD_BYTES, DEFAULT_BLOB_THRESHOLD_BYTES, 1)
        : null;
    this.blobRetireGraceMs = parsePositiveInt(
      env.KEYSTONE_BLOB_RETIRE_GRACE_MS,
      DEFAULT_BLOB_RETIRE_GRACE_MS,
      0,
    );
    this.blobPendingTtlMs = parsePositiveInt(
      env.KEYSTONE_BLOB_PENDING_TTL_MS,
      DEFAULT_BLOB_PENDING_TTL_MS,
      1,
    );
    this.load = new ShardLoadTracker(this.config.rpsWindowSeconds);
    const sql: KeystoneSqlStorage = this.ctx.storage.sql;
    this.core = new KeystoneShardCore(ShardId.fromDoId(this.ctx.id), sql, this.ctx.storage);
    this.scheduler = new DurabilityScheduler({ context: this.ctx });
    this.jobs = new Durability({
      scheduler: this.scheduler,
      retries: { maxAttempts: 8 },
      methods: {
        notifyRouter: { retries: { maxAttempts: 16 } },
        notifyRouterMerge: { retries: { maxAttempts: 16 } },
      },
      handlers: {
        split: async ({ payload }: DurableCall<SplitJobPayload>) => {
          // Ignore cloned Durability jobs after a verbatim SQLite snapshot restore on R.
          if (payload.sourceShardId !== this.ctx.id.toString()) {
            return false;
          }
          const table = this.resolveTableName(payload.table);
          const metaBefore = this.core.meta();
          const currentSplitEpoch = this.core.splitEpoch();
          // Crash/fault recovery: commitSplit already succeeded on a prior attempt and advanced
          // splitEpoch, but enqueueRouterNotice threw before returning. Retry only the router
          // notice without starting a second split.
          if (
            payload.expectedEpoch !== undefined &&
            currentSplitEpoch > payload.expectedEpoch &&
            metaBefore.status === "active"
          ) {
            if (metaBefore.hi !== null && metaBefore.rightShardId !== null) {
              const nowMs = Date.now();
              const leftStats = this.core.nextStatsReport(
                this.effectiveBytes(),
                this.load.rps(nowMs),
                nowMs,
              );
              await this.enqueueRouterNotice(
                metaBefore.hi,
                metaBefore.rightShardId,
                table,
                this.core.jurisdiction(),
                leftStats,
                undefined,
                true,
              );
            }
            return true;
          }
          const outcome = await this.executeSplit(undefined, payload.trigger, table, true);
          if (outcome.copyFailed) {
            throw new Error(
              `KEYSTONE shard ${this.ctx.id.toString()} failed to copy split payload`,
            );
          }
          if (outcome.notice === null && this.core.meta().status === "active") {
            // No-op split (e.g. shard shrank below 2 rows or held only 1 colocation group):
            // advance split_epoch so future auto-splits are never locked out by
            // DuplicateDurableCallError on `split:${table}:${epoch}`.
            this.core.bumpSplitEpoch();
          }
          return outcome.notice !== null;
        },
        notifyRouter: async ({ payload }: DurableCall<NotifyRouterPayload>) => {
          if (payload.sourceShardId !== this.ctx.id.toString()) {
            return false;
          }
          const jurisdiction = Jurisdiction.parseNullable(
            payload.jurisdiction ?? this.core.jurisdiction(),
          );
          const router = this.routerNamespace(jurisdiction).getByName(
            KeystoneRouterCore.nameFor(payload.table),
          );
          const splitKey = OrderedTerm.fromHex(payload.splitKeyHex);
          const applied = await router.applyNotice(
            toWireSplitNotice({
              splitKey,
              rightShardId: ShardId.parse(payload.rightShardId),
              ...(payload.leftStats !== undefined
                ? { leftStats: deserializeStatsReport(payload.leftStats) }
                : {}),
              ...(payload.rightStats !== undefined
                ? { rightStats: deserializeStatsReport(payload.rightStats) }
                : {}),
            }),
            payload.table,
            jurisdiction,
          );
          // Once the router knows about rightShardId, durably wake the outbox drainer so any
          // outbox rows moved to R during the split are guaranteed to be discovered & drained
          // even if an earlier best-effort wake ran before notifyRouter succeeded.
          if (this.core.outboxEnabled() && this.env.KEYSTONE_OUTBOX_DRAINER !== undefined) {
            const scopedDrainer =
              jurisdiction !== null
                ? this.env.KEYSTONE_OUTBOX_DRAINER.jurisdiction(jurisdiction)
                : this.env.KEYSTONE_OUTBOX_DRAINER;
            await scopedDrainer
              .getByName(KeystoneOutboxDrainerDO.nameFor(payload.table))
              .notifyPending(payload.table, jurisdiction);
          }
          return applied;
        },
        notifyRouterMerge: async ({ payload }: DurableCall<NotifyRouterMergePayload>) => {
          if (payload.sourceShardId !== this.ctx.id.toString()) {
            return false;
          }
          const jurisdiction = Jurisdiction.parseNullable(
            payload.jurisdiction ?? this.core.jurisdiction(),
          );
          const router = this.routerNamespace(jurisdiction).getByName(
            KeystoneRouterCore.nameFor(payload.table),
          );
          return await router.applyMergeNotice(
            toWireMergeNotice({
              leftShardId: ShardId.parse(payload.sourceShardId),
              retiredShardId: ShardId.parse(payload.retiredShardId),
              mergedKey: OrderedTerm.fromHex(payload.mergedKeyHex),
              newHi: payload.newHiHex !== null ? OrderedTerm.fromHex(payload.newHiHex) : null,
              ...(payload.leftStats !== undefined
                ? { leftStats: deserializeStatsReport(payload.leftStats) }
                : {}),
            }),
            payload.table,
            jurisdiction,
          );
        },
      },
    });
    this.alarms = new DurabilityAlarms({
      scheduler: this.scheduler,
      handlers: {
        reapTtl: async () => {
          await this.runTtlReap();
        },
        recoverSplit: async () => {
          const status = this.core.meta().status;
          if (status !== "splitting" && status !== "merging") return;
          this.recoverSplitInFlight = true;
          try {
            if (status === "splitting") {
              await this.executeSplit(undefined, "size", undefined, true);
            } else {
              await this.executeMergeRight(undefined);
            }
          } finally {
            this.recoverSplitInFlight = false;
          }
          const afterStatus = this.core.meta().status;
          if (afterStatus === "splitting" || afterStatus === "merging") {
            throw new Error(
              `KEYSTONE shard ${this.ctx.id.toString()} remains in ${afterStatus} after recovery attempt`,
            );
          }
        },
        wakeDrainer: async () => {
          this.scheduledDrainerWakeAtMs = null;
          const drainerNs = this.env.KEYSTONE_OUTBOX_DRAINER;
          if (drainerNs === undefined || !this.core.outboxEnabled()) return;
          if (this.core.outboxCount() === 0) return;
          const table = this.core.tableName();
          const jurisdiction = this.core.jurisdiction();
          const scopedNs = jurisdiction !== null ? drainerNs.jurisdiction(jurisdiction) : drainerNs;
          await scopedNs
            .getByName(KeystoneOutboxDrainerDO.nameFor(table))
            .notifyPending(table, jurisdiction);
        },
        gcBlobs: async () => {
          await this.runBlobGc();
        },
      },
    });
    this.shard = new DurabilityShard<OrderedTerm>({
      selfId: this.ctx.id.toString(),
      storage: this.ctx.storage,
      scheduler: this.scheduler,
      partition: {
        // Shard-control jobs (`split`, `notifyRouter`) stay on L and are dropped on R.
        calls: (_call, { side }) => (side === "left" ? "left" : "drop"),
        // Drop non-reconciled alarms on R; `reapTtl` is derived from surviving user rows below.
        alarms: (_alarm, { side }) => (side === "left" ? { action: "keep" } : { action: "drop" }),
      },
      reconcileAlarms: ({ sql: shardSql }) => {
        const row = shardSql
          .exec(
            "SELECT MIN(expires_at_ms) AS next_deadline FROM keystone_kv WHERE expires_at_ms IS NOT NULL",
          )
          .one();
        const nextDeadline = row["next_deadline"];
        const gcRow = shardSql
          .exec("SELECT MIN(delete_after_ms) AS next_gc FROM keystone_blob_gc")
          .one();
        const nextGc = gcRow["next_gc"];
        return [
          {
            name: "reapTtl",
            at: typeof nextDeadline === "number" ? nextDeadline : null,
          },
          {
            name: "recoverSplit",
            at: null,
          },
          {
            name: "wakeDrainer",
            at: null,
          },
          {
            name: "gcBlobs",
            at: typeof nextGc === "number" ? nextGc : null,
          },
        ];
      },
    });
    this.watchHub = new ShardWatchHub(this.ctx);
  }

  private resolveTableName(explicit?: string): TableName {
    if (explicit !== undefined && explicit.length > 0) {
      const parsed = TableName.parse(explicit);
      this.core.setTableName(parsed);
      return parsed;
    }
    const persisted = this.core.persistedTableName();
    if (persisted !== null) {
      return persisted;
    }
    const doName = this.ctx.id.name;
    if (doName !== undefined && doName.startsWith(ROOT_NAME_PREFIX)) {
      const derived = doName.slice(ROOT_NAME_PREFIX.length);
      if (derived.length > 0) {
        const parsed = TableName.parse(derived);
        this.core.setTableName(parsed);
        return parsed;
      }
    }
    return TableName.DEFAULT;
  }

  private shardNamespace(
    jurisdiction: Jurisdiction | null,
  ): DurableObjectNamespace<KeystoneShardDO> {
    return jurisdiction !== null
      ? this.env.KEYSTONE_SHARD.jurisdiction(jurisdiction)
      : this.env.KEYSTONE_SHARD;
  }

  private routerNamespace(
    jurisdiction: Jurisdiction | null,
  ): DurableObjectNamespace<KeystoneRouterRpcStub & Rpc.DurableObjectBranded> {
    return jurisdiction !== null
      ? this.env.KEYSTONE_ROUTER.jurisdiction(jurisdiction)
      : this.env.KEYSTONE_ROUTER;
  }

  private resolveJurisdiction(explicit?: string | null): Jurisdiction | null {
    const persisted = this.core.jurisdiction();
    if (persisted !== null) {
      return persisted;
    }
    const parsed = Jurisdiction.parseNullable(explicit);
    if (parsed !== null) {
      this.core.setJurisdiction(parsed);
    }
    return parsed;
  }

  private isRootShard(table: TableName, jurisdiction: Jurisdiction | null): boolean {
    return this.shardNamespace(jurisdiction)
      .idFromName(KeystoneShardDO.rootName(table))
      .equals(this.ctx.id);
  }

  private ensureRootIfUnused(
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): TableName {
    const resolved = this.resolveTableName(table);
    const resolvedJurisdiction = this.resolveJurisdiction(jurisdiction);
    const parsedDepth = ColocationDepth.parseNullable(colocationDepth);
    const status = this.core.meta().status;
    if (status === "unused" && this.isRootShard(resolved, resolvedJurisdiction)) {
      this.core.initRoot(resolved, resolvedJurisdiction, parsedDepth);
    } else if (parsedDepth !== null && status !== "unused" && !this.core.isUnsettledSnapshot()) {
      this.core.setColocationDepth(parsedDepth);
    }
    return resolved;
  }

  private noteWrittenKey(keyOrGroup: OrderedTerm): void {
    if (this.knownSingleGroup === null) return;
    const depth = this.core.colocationDepth();
    if (depth === null) {
      this.knownSingleGroup = null;
      return;
    }
    const group = keyOrGroup.prefixOfDepth(depth);
    if (group === null || !group.equals(this.knownSingleGroup)) {
      this.knownSingleGroup = null;
    }
  }

  private canAutoSplit(): boolean {
    if (this.core.rowCount() < MIN_SPLIT_ROWS) {
      return false;
    }
    const depth = this.core.colocationDepth();
    if (depth === null) {
      return true;
    }
    if (this.knownSingleGroup !== null) {
      return false;
    }
    const sole = this.core.soleColocationGroup();
    if (sole !== null) {
      this.knownSingleGroup = sole;
      return false;
    }
    return true;
  }

  private isWatchLogActive(nowMs: number): boolean {
    if (this.watchHub.activeCount() > 0) {
      this.watchActiveUntilMs = nowMs + WATCH_LOG_GRACE_MS;
      return true;
    }
    return nowMs < this.watchActiveUntilMs;
  }

  private persistedReapAlarmMs(nowMs: number): number | null {
    if (this.ttlReapInFlight) {
      return null;
    }
    try {
      const rows = this.ctx.storage.sql
        .exec(
          "SELECT scheduled_at FROM durability_alarms WHERE channel = 'default' AND name = 'reapTtl' AND status = 'pending' LIMIT 1",
        )
        .toArray();
      const raw = rows[0]?.["scheduled_at"];
      // Never trust an already-due/overdue alarm row as covering a new write: it may be
      // currently settling and about to be deleted by DurabilityAlarms.complete().
      return typeof raw === "number" && Number.isFinite(raw) && raw > nowMs ? raw : null;
    } catch {
      return null;
    }
  }

  private databaseSizeBytes(): number {
    const size = this.ctx.storage.sql.databaseSize;
    return typeof size === "number" && Number.isFinite(size) ? size : 0;
  }

  private effectiveBytes(): number {
    return this.core.liveStorageBytes();
  }

  private isLate(issuedAt: number | undefined, nowMs: number): boolean {
    return issuedAt !== undefined && nowMs - issuedAt > this.config.maxLatenessMs;
  }

  private async maybeScheduleRpsSplit(nowMs: number, table?: string): Promise<void> {
    if (this.load.rps(nowMs) < this.config.maxRps) {
      return;
    }
    if (nowMs >= this.lastRpsSplitAt && nowMs - this.lastRpsSplitAt < this.config.splitCooldownMs) {
      return;
    }
    if (!this.canAutoSplit()) {
      return;
    }
    const resolvedTable = this.resolveTableName(table);
    await this.scheduleSplit(resolvedTable, "rps");
    this.lastRpsSplitAt = nowMs;
  }

  private async maybeScheduleSizeSplit(table: string): Promise<void> {
    const overBytes = this.effectiveBytes() >= this.config.splitBytes;
    const overRows =
      this.config.splitRows !== null && this.core.rowCount() >= this.config.splitRows;
    if ((overBytes || overRows) && this.canAutoSplit()) {
      await this.scheduleSplit(table, "size");
    }
  }

  initRoot(table: string, jurisdiction?: string | null, colocationDepth?: number | null): void {
    this.core.initRoot(
      TableName.parse(table),
      Jurisdiction.parseNullable(jurisdiction),
      ColocationDepth.parseNullable(colocationDepth),
    );
  }

  meta(): WireShardMeta {
    return toWireShardMeta(this.core.meta());
  }

  rowCount(): number {
    return this.core.rowCount();
  }

  stats(
    table?: string,
    jurisdiction?: string | null,
  ): {
    status: string;
    tableName: string;
    jurisdiction: string | null;
    rowCount: number;
    outboxCount: number;
    kvBytes: number;
    databaseSize: number;
    liveBytes: number;
    rps: number;
    inFlight: number;
    averageProcessingMs: number | null;
    rightShardId: string | null;
    splitEpoch: number;
    lo: Uint8Array;
    hi: Uint8Array | null;
  } {
    this.ensureRootIfUnused(table, jurisdiction);
    const meta = this.core.meta();
    const loadSnap = this.routing.snapshot(0);
    return {
      status: meta.status,
      tableName: this.core.tableName(),
      jurisdiction: this.core.jurisdiction(),
      rowCount: this.core.rowCount(),
      outboxCount: this.core.outboxCount(),
      kvBytes: this.core.kvBytes(),
      databaseSize: this.databaseSizeBytes(),
      liveBytes: this.core.liveStorageBytes(),
      rps: this.load.rps(Date.now()),
      inFlight: loadSnap.inbound.inFlight,
      averageProcessingMs: loadSnap.inbound.averageProcessingMs,
      rightShardId: meta.rightShardId,
      splitEpoch: this.core.splitEpoch(),
      lo: meta.lo.toBytes(),
      hi: meta.hi !== null ? meta.hi.toBytes() : null,
    };
  }

  async put(
    key: Uint8Array,
    value: Uint8Array,
    expected?: Uint8Array | null,
    table?: string,
    issuedAt?: number,
    recordOutbox?: boolean,
    jurisdiction?: string | null,
    expiresAtMs?: number | null,
    expectedVersion?: number,
    colocationDepth?: number | null,
  ): Promise<WirePutResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const term = OrderedTerm.parse(key);
      const moved = this.core.movedFor(term);
      if (moved !== null) {
        return toWirePutResult(moved);
      }
      this.load.record(nowMs, term);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);

      const parsedExpected =
        expected === undefined
          ? undefined
          : expected === null
            ? null
            : EncodedValue.parse(expected);
      const expectedSha256 =
        parsedExpected !== undefined &&
        parsedExpected !== null &&
        this.blobThresholdBytes !== null &&
        parsedExpected.byteLength >= this.blobThresholdBytes
          ? await sha256Hex(parsedExpected.toBytes())
          : undefined;
      const parsedExpectedVersion =
        expectedVersion !== undefined ? LamportVersion.parse(expectedVersion) : undefined;
      const encodedValue = EncodedValue.parse(value);
      const offloaded = await this.maybeOffloadValue(encodedValue, resolvedTable, nowMs);
      const normalizedExpiresAt =
        expiresAtMs !== undefined && expiresAtMs !== null ? expiresAtMs : null;
      // Arm the TTL reap alarm BEFORE committing keystone_kv so a storage/alarm failure
      // can never strand a committed TTL row without a scheduled reap alarm.
      if (normalizedExpiresAt !== null) {
        await this.ensureTtlReapScheduled(normalizedExpiresAt);
      }
      const recordWatchLog = this.isWatchLogActive(nowMs);
      const result = this.core.put(term, offloaded.stored, parsedExpected, {
        maxBytes: this.config.maxBytes,
        currentBytes: this.effectiveBytes(),
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog,
        nowMs,
        expiresAtMs: normalizedExpiresAt,
        retryAfterMs: retryAfterDelayMs(),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(expectedSha256 !== undefined ? { expectedSha256 } : {}),
        ...(parsedExpectedVersion !== undefined ? { expectedVersion: parsedExpectedVersion } : {}),
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
      });

      if (!result.ok || !result.swapped) {
        if (offloaded.r2Key !== null) {
          this.core.markPendingBlobDue([offloaded.r2Key], nowMs);
          await this.ensureBlobGcScheduled(nowMs);
        }
      }

      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
        return toWirePutResult(result);
      }
      if (!result.ok && result.code === "OVERLOADED") {
        if (result.reason === "OUTBOX_BACKPRESSURE") {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        } else {
          await this.maybeScheduleSizeSplit(resolvedTable);
        }
        return toWirePutResult(result);
      }
      if (result.ok && result.swapped) {
        this.noteWrittenKey(term);
        if (this.watchHub.activeCount() > 0) {
          this.watchHub.broadcastEvent({
            version: result.version ?? this.core.versionClock(),
            key: term,
            op: "put",
            value: encodedValue,
            expiresAtMs: normalizedExpiresAt,
          });
        }
        if (normalizedExpiresAt !== null) {
          await this.ensureTtlReapScheduled(normalizedExpiresAt);
        }
        if (result.previous !== null && result.previous.isBlobRef()) {
          await this.scheduleBlobGcIfNeeded();
        }
        if (this.core.outboxEnabled()) {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        await this.maybeScheduleSizeSplit(resolvedTable);
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await this.hydrateWirePut(result, encodedValue);
    } finally {
      finish();
    }
  }

  // Coalesced batch put RPC: writes N entries in a single SQLite transaction (1 SRS quorum ack)
  // and schedules at most one TTL alarm for the batch.
  async batchPut(
    entries: readonly WireBatchPutEntry[],
    table?: string,
    issuedAt?: number,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<readonly WirePutResult[]> {
    if (entries.length === 0) return [];
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const parsedItems: CoreBatchPutItem[] = entries.map((entry) => ({
        key: OrderedTerm.parse(entry.key),
        value: EncodedValue.parse(entry.value),
        ...(entry.expected !== undefined
          ? {
              expected: entry.expected === null ? null : EncodedValue.parse(entry.expected),
            }
          : {}),
        ...(entry.expectedVersion !== undefined
          ? { expectedVersion: LamportVersion.parse(entry.expectedVersion) }
          : {}),
        ...(entry.recordOutbox !== undefined ? { recordOutbox: entry.recordOutbox } : {}),
        ...(entry.expiresAtMs !== undefined ? { expiresAtMs: entry.expiresAtMs } : {}),
      }));

      // Fast read-only routing check BEFORE load tracking and queue-lateness shedding
      // so stale clients targeting moved keys immediately receive MOVED without polluting
      // this shard's RPS/hot-key tracker.
      const preMoved = parsedItems.map((item) => this.core.movedFor(item.key));
      const allMoved = preMoved.every((m) => m !== null);
      if (allMoved) {
        return preMoved.map((m) => {
          if (m === null) {
            throw new Error("batchPut() invariant violation: expected MOVED result");
          }
          return toWirePutResult(m);
        });
      }

      for (let i = 0; i < parsedItems.length; i += 1) {
        const item = parsedItems[i];
        if (item !== undefined && preMoved[i] === null) {
          this.load.record(nowMs, item.key);
        }
      }
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        const overloaded = overloadedResponse("QUEUE_LATENESS");
        return preMoved.map((m) => (m !== null ? toWirePutResult(m) : overloaded));
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const inlineByIndex = parsedItems.map((item) => item.value);
      const uploadedR2Keys: (string | null)[] = parsedItems.map(() => null);
      const storedItems: CoreBatchPutItem[] = await Promise.all(
        parsedItems.map(async (item, idx) => {
          if (preMoved[idx] !== null) return item;
          const off = await this.maybeOffloadValue(item.value, resolvedTable, nowMs);
          uploadedR2Keys[idx] = off.r2Key;
          const expSha =
            item.expected !== undefined &&
            item.expected !== null &&
            this.blobThresholdBytes !== null &&
            item.expected.byteLength >= this.blobThresholdBytes
              ? await sha256Hex(item.expected.toBytes())
              : undefined;
          return {
            ...item,
            value: off.stored,
            ...(expSha !== undefined ? { expectedSha256: expSha } : {}),
          };
        }),
      );
      const inlineByR2Key = new Map<string, EncodedValue>();
      for (let i = 0; i < uploadedR2Keys.length; i += 1) {
        const k = uploadedR2Keys[i];
        const v = inlineByIndex[i];
        if (k !== null && k !== undefined && v !== undefined) {
          inlineByR2Key.set(k, v);
        }
      }
      let preMinTtlDeadline: number | null = null;
      for (let i = 0; i < storedItems.length; i += 1) {
        if (preMoved[i] !== null) continue;
        const exp = storedItems[i]?.expiresAtMs;
        if (exp !== undefined && exp !== null) {
          preMinTtlDeadline = preMinTtlDeadline === null ? exp : Math.min(preMinTtlDeadline, exp);
        }
      }
      if (preMinTtlDeadline !== null) {
        await this.ensureTtlReapScheduled(preMinTtlDeadline);
      }
      const hasWatchers = this.watchHub.activeCount() > 0;
      const recordWatchLog = this.isWatchLogActive(nowMs);
      const results = this.core.batchPut(storedItems, {
        maxBytes: this.config.maxBytes,
        currentBytes: this.effectiveBytes(),
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog,
        nowMs,
        retryAfterMs: retryAfterDelayMs(),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(hasWatchers
          ? {
              onCommittedEvent: (event) => {
                const ref = event.value?.asBlobRef() ?? null;
                const hydrated =
                  ref !== null ? (inlineByR2Key.get(ref.key) ?? event.value) : event.value;
                this.watchHub.broadcastEvent({ ...event, value: hydrated });
              },
            }
          : {}),
      });

      let minTtlDeadline: number | null = null;
      let anySwapped = false;
      let anyOutboxBackpressure = false;
      let anySizeOverload = false;
      let anyRetry = false;
      let anyRetiredBlob = false;
      const uncommittedR2Keys: string[] = [];

      for (let i = 0; i < results.length; i += 1) {
        const res = results[i];
        const uploadedKey = uploadedR2Keys[i] ?? null;
        if (res === undefined) continue;
        if (!res.ok) {
          if (uploadedKey !== null) uncommittedR2Keys.push(uploadedKey);
          if (res.code === "RETRY") {
            anyRetry = true;
          } else if (res.code === "OVERLOADED") {
            if (res.reason === "OUTBOX_BACKPRESSURE") {
              anyOutboxBackpressure = true;
            } else if (res.reason === "SHARD_SIZE_LIMIT") {
              anySizeOverload = true;
            }
          }
          continue;
        }
        if (!res.swapped) {
          if (uploadedKey !== null) uncommittedR2Keys.push(uploadedKey);
          continue;
        }
        anySwapped = true;
        if (res.previous !== null && res.previous.isBlobRef()) {
          anyRetiredBlob = true;
        }
        const item = parsedItems[i];
        if (item !== undefined) {
          this.noteWrittenKey(item.key);
        }
        if (res.expiresAtMs !== undefined) {
          minTtlDeadline =
            minTtlDeadline === null ? res.expiresAtMs : Math.min(minTtlDeadline, res.expiresAtMs);
        }
      }

      if (uncommittedR2Keys.length > 0) {
        this.core.markPendingBlobDue(uncommittedR2Keys, nowMs);
        await this.ensureBlobGcScheduled(nowMs);
      } else if (anyRetiredBlob) {
        await this.scheduleBlobGcIfNeeded();
      }

      if (anyRetry) {
        this.maybeRecoverStalledSplit(resolvedTable);
      }

      if (minTtlDeadline !== null) {
        await this.ensureTtlReapScheduled(minTtlDeadline);
      }
      if (anyOutboxBackpressure) {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
      } else if (anySwapped && this.core.outboxEnabled()) {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
      }
      if (anySizeOverload || anySwapped) {
        await this.maybeScheduleSizeSplit(resolvedTable);
      }
      if (anySwapped) {
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await Promise.all(
        results.map((res, idx) => this.hydrateWirePut(res, inlineByIndex[idx])),
      );
    } finally {
      finish();
    }
  }

  // O(1) single-shard atomic multi-key CAS transaction within one colocation group.
  async tx(
    group: Uint8Array,
    checks: readonly WireTxCheck[],
    ops: readonly WireTxOp[],
    table?: string,
    issuedAt?: number,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<WireTxResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const parsedGroup = OrderedTerm.parse(group);
      const moved = this.core.movedFor(parsedGroup);
      if (moved !== null) {
        return toWireTxResult(moved);
      }
      this.load.record(nowMs, parsedGroup);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const rawChecks = checks.map(fromWireTxCheck);
      const parsedChecks: CoreTxCheck[] = await Promise.all(
        rawChecks.map(async (check): Promise<CoreTxCheck> => {
          if (
            check.kind === "expected" &&
            this.blobThresholdBytes !== null &&
            check.expected.byteLength >= this.blobThresholdBytes
          ) {
            return {
              ...check,
              expectedSha256: await sha256Hex(check.expected.toBytes()),
            };
          }
          return check;
        }),
      );
      const rawOps = ops.map(fromWireTxOp);
      const txUploadedKeys: string[] = [];
      const txInlineByR2Key = new Map<string, EncodedValue>();
      const parsedOps: CoreTxOp[] = await Promise.all(
        rawOps.map(async (op): Promise<CoreTxOp> => {
          if (op.op !== "put") return op;
          const off = await this.maybeOffloadValue(op.value, resolvedTable, nowMs);
          if (off.r2Key !== null) {
            txUploadedKeys.push(off.r2Key);
            txInlineByR2Key.set(off.r2Key, op.value);
          }
          return { ...op, value: off.stored };
        }),
      );
      let preMinTtlDeadline: number | null = null;
      for (const op of parsedOps) {
        if (op.op === "put" && op.expiresAtMs !== undefined && op.expiresAtMs !== null) {
          preMinTtlDeadline =
            preMinTtlDeadline === null
              ? op.expiresAtMs
              : Math.min(preMinTtlDeadline, op.expiresAtMs);
        }
      }
      if (preMinTtlDeadline !== null) {
        await this.ensureTtlReapScheduled(preMinTtlDeadline);
      }
      const hasWatchers = this.watchHub.activeCount() > 0;
      const recordWatchLog = this.isWatchLogActive(nowMs);

      const result = this.core.tx(parsedGroup, parsedChecks, parsedOps, {
        maxBytes: this.config.maxBytes,
        currentBytes: this.effectiveBytes(),
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog,
        nowMs,
        retryAfterMs: retryAfterDelayMs(),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(hasWatchers
          ? {
              onCommittedEvent: (event) => {
                const ref = event.value?.asBlobRef() ?? null;
                const hydrated =
                  ref !== null ? (txInlineByR2Key.get(ref.key) ?? event.value) : event.value;
                this.watchHub.broadcastEvent({ ...event, value: hydrated });
              },
            }
          : {}),
      });

      if ((!result.ok || !result.committed) && txUploadedKeys.length > 0) {
        this.core.markPendingBlobDue(txUploadedKeys, nowMs);
        await this.ensureBlobGcScheduled(nowMs);
      }

      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
        return toWireTxResult(result);
      }
      if (!result.ok && result.code === "OVERLOADED") {
        if (result.reason === "OUTBOX_BACKPRESSURE") {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        } else {
          await this.maybeScheduleSizeSplit(resolvedTable);
        }
        return toWireTxResult(result);
      }
      if (result.ok && result.committed && parsedOps.length > 0) {
        this.noteWrittenKey(parsedGroup);
        let minTtlDeadline: number | null = null;
        for (const op of parsedOps) {
          if (op.op === "put" && op.expiresAtMs !== undefined && op.expiresAtMs !== null) {
            minTtlDeadline =
              minTtlDeadline === null ? op.expiresAtMs : Math.min(minTtlDeadline, op.expiresAtMs);
          }
        }
        if (minTtlDeadline !== null) {
          await this.ensureTtlReapScheduled(minTtlDeadline);
        }
        await this.scheduleBlobGcIfNeeded();
        if (this.core.outboxEnabled()) {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        await this.maybeScheduleSizeSplit(resolvedTable);
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await this.hydrateWireTx(result);
    } finally {
      finish();
    }
  }

  async rm(
    key: Uint8Array,
    table?: string,
    issuedAt?: number,
    expected?: Uint8Array,
    recordOutbox?: boolean,
    jurisdiction?: string | null,
    expectedVersion?: number,
    colocationDepth?: number | null,
  ): Promise<WireRmResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const term = OrderedTerm.parse(key);
      const moved = this.core.movedFor(term);
      if (moved !== null) {
        return toWireRmResult(moved);
      }
      this.load.record(nowMs, term);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const parsedExpected = expected !== undefined ? EncodedValue.parse(expected) : undefined;
      const expectedSha256 =
        parsedExpected !== undefined &&
        this.blobThresholdBytes !== null &&
        parsedExpected.byteLength >= this.blobThresholdBytes
          ? await sha256Hex(parsedExpected.toBytes())
          : undefined;
      const parsedExpectedVersion =
        expectedVersion !== undefined ? LamportVersion.parse(expectedVersion) : undefined;
      const recordWatchLog = this.isWatchLogActive(nowMs);
      const result = this.core.rm(term, parsedExpected, {
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog,
        nowMs,
        retryAfterMs: retryAfterDelayMs(),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(expectedSha256 !== undefined ? { expectedSha256 } : {}),
        ...(parsedExpectedVersion !== undefined ? { expectedVersion: parsedExpectedVersion } : {}),
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
      });
      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
        return toWireRmResult(result);
      }
      if (!result.ok && result.code === "OVERLOADED" && result.reason === "OUTBOX_BACKPRESSURE") {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        return toWireRmResult(result);
      }
      if (result.ok && result.deleted) {
        if (this.watchHub.activeCount() > 0) {
          this.watchHub.broadcastEvent({
            version: result.version ?? this.core.versionClock(),
            key: term,
            op: "rm",
            value: null,
            expiresAtMs: null,
          });
        }
        if (result.previous !== null && result.previous.isBlobRef()) {
          await this.scheduleBlobGcIfNeeded();
        }
        if (this.core.outboxEnabled()) {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await this.hydrateWireRm(result);
    } finally {
      finish();
    }
  }

  enableOutbox(table?: string, jurisdiction?: string | null): void {
    this.ensureRootIfUnused(table, jurisdiction);
    this.core.enableOutbox();
  }

  async readOutbox(
    limit?: number,
    table?: string,
    jurisdiction?: string | null,
  ): Promise<readonly WireOutboxEntry[]> {
    this.ensureRootIfUnused(table, jurisdiction);
    const entries = this.core.readOutbox(limit);
    return await this.hydrateWireOutbox(entries);
  }

  async ackOutbox(
    seqs: readonly number[],
    table?: string,
    jurisdiction?: string | null,
  ): Promise<number> {
    this.ensureRootIfUnused(table, jurisdiction);
    const acked = this.core.ackOutbox(seqs.map((s) => OutboxSeq.parse(s)));
    if (acked > 0 && this.core.outboxCount() === 0) {
      await this.scheduleBlobGcIfNeeded();
    }
    return acked;
  }

  private async armDrainerWake(targetMs: number, nowMs: number): Promise<void> {
    if (this.scheduledDrainerWakeAtMs !== null && this.scheduledDrainerWakeAtMs > nowMs) {
      return;
    }
    const at = Math.max(nowMs + 1, targetMs);
    try {
      await this.alarms.wakeDrainer(at);
      this.scheduledDrainerWakeAtMs = at;
    } catch {
      this.scheduledDrainerWakeAtMs = null;
    }
  }

  private async maybeNotifyOutboxDrainer(
    nowMs: number,
    table: TableName,
    urgent: boolean,
  ): Promise<void> {
    const drainerNs = this.env.KEYSTONE_OUTBOX_DRAINER;
    if (drainerNs === undefined) return;
    if (!urgent && nowMs - this.lastDrainerNotifyAt < OUTBOX_DRAINER_NOTIFY_INTERVAL_MS) {
      // Trailing-edge durable wake so writes inside the throttle window are never stranded
      // if the drainer already finished its previous batch and went idle.
      await this.armDrainerWake(
        this.lastDrainerNotifyAt + OUTBOX_DRAINER_NOTIFY_INTERVAL_MS,
        nowMs,
      );
      return;
    }
    this.lastDrainerNotifyAt = nowMs;
    const jurisdiction = this.core.jurisdiction();
    const scopedNs = jurisdiction !== null ? drainerNs.jurisdiction(jurisdiction) : drainerNs;
    try {
      await scopedNs
        .getByName(KeystoneOutboxDrainerDO.nameFor(table))
        .notifyPending(table, jurisdiction);
    } catch {
      // Transient wake failure: reset throttle and arm durable retry alarm (0 SRS writes on happy path).
      this.lastDrainerNotifyAt = Number.NEGATIVE_INFINITY;
      await this.armDrainerWake(nowMs + OUTBOX_DRAINER_NOTIFY_INTERVAL_MS, nowMs);
    }
  }

  private maybeScheduleStatsReport(nowMs: number, table: string): void {
    this.dirtyOpsSinceReport += 1;
    const due =
      this.dirtyOpsSinceReport >= STATS_REPORT_DELTA_OPS ||
      nowMs - this.lastStatsReportAt >= STATS_REPORT_INTERVAL_MS;
    if (!due) return;
    this.dirtyOpsSinceReport = 0;
    this.lastStatsReportAt = nowMs;
    this.ctx.waitUntil(
      this.pushStatsToRouter(table, nowMs).catch(() => {
        // Best-effort telemetry; splits also push authoritative stats durably.
      }),
    );
  }

  private async pushStatsToRouter(table: string, nowMs: number): Promise<ShardStatsReport> {
    const report = this.core.nextStatsReport(this.effectiveBytes(), this.load.rps(nowMs), nowMs);
    const jurisdiction = this.core.jurisdiction();
    const router = this.routerNamespace(jurisdiction).getByName(KeystoneRouterCore.nameFor(table));
    await router.reportStats(toWireShardStatsReport(report), table, jurisdiction);
    return report;
  }

  async reportStats(table?: string, jurisdiction?: string | null): Promise<WireShardStatsReport> {
    const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);
    const nowMs = Date.now();
    this.dirtyOpsSinceReport = 0;
    this.lastStatsReportAt = nowMs;
    const report = await this.pushStatsToRouter(resolvedTable, nowMs);
    return toWireShardStatsReport(report);
  }

  private async scheduleSplit(table: string, trigger: SplitTrigger): Promise<void> {
    const epoch = this.core.splitEpoch();
    try {
      await this.jobs.split({
        id: `split:${table}:${epoch}`,
        payload: {
          sourceShardId: this.ctx.id.toString(),
          table,
          trigger,
          jurisdiction: this.core.jurisdiction(),
          expectedEpoch: epoch,
        },
      });
    } catch (err) {
      if (err instanceof DuplicateDurableCallError || err instanceof DuplicateDurablePayloadError) {
        return; // split for this epoch is already durably scheduled (possibly by another trigger)
      }
      throw err;
    }
  }

  async get(
    key: Uint8Array,
    issuedAt?: number,
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<WireGetResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const term = OrderedTerm.parse(key);
      const moved = this.core.movedFor(term);
      if (moved !== null) {
        return toWireGetResult(moved);
      }
      this.load.record(nowMs, term);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const result = this.core.get(term, nowMs);
      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await this.hydrateWireGet(result);
    } finally {
      finish();
    }
  }

  async batchGet(
    keys: readonly Uint8Array[],
    table?: string,
    issuedAt?: number,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<readonly WireGetResult[]> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      if (keys.length === 0) return [];
      const terms = keys.map((k) => OrderedTerm.parse(k));
      for (const term of terms) {
        this.load.record(nowMs, term);
      }
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return terms.map(() => overloadedResponse("QUEUE_LATENESS"));
      }
      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const results = this.core.batchGet(terms, nowMs);
      if (results.some((r) => !r.ok && r.code === "RETRY")) {
        this.maybeRecoverStalledSplit(resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await Promise.all(results.map((r) => this.hydrateWireGet(r)));
    } finally {
      finish();
    }
  }

  async batchRm(
    items: readonly WireBatchRmEntry[],
    table?: string,
    issuedAt?: number,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<readonly WireRmResult[]> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      if (items.length === 0) return [];
      const parsedItems: CoreBatchRmItem[] = await Promise.all(
        items.map(async (item): Promise<CoreBatchRmItem> => {
          const key = OrderedTerm.parse(item.key);
          this.load.record(nowMs, key);
          const expected =
            item.expected !== undefined ? EncodedValue.parse(item.expected) : undefined;
          const expectedSha256 =
            expected !== undefined &&
            this.blobThresholdBytes !== null &&
            expected.byteLength >= this.blobThresholdBytes
              ? await sha256Hex(expected.toBytes())
              : undefined;
          return {
            key,
            ...(expected !== undefined ? { expected } : {}),
            ...(expectedSha256 !== undefined ? { expectedSha256 } : {}),
            ...(item.expectedVersion !== undefined
              ? { expectedVersion: LamportVersion.parse(item.expectedVersion) }
              : {}),
            ...(item.recordOutbox !== undefined ? { recordOutbox: item.recordOutbox } : {}),
          };
        }),
      );

      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return parsedItems.map(() => overloadedResponse("QUEUE_LATENESS"));
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const hasActiveWatchers = this.watchHub.activeCount() > 0;
      const results = this.core.batchRm(parsedItems, {
        maxOutboxRows: this.config.maxOutboxRows,
        nowMs,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog: this.isWatchLogActive(nowMs),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(hasActiveWatchers
          ? {
              onCommittedEvent: (event) => {
                this.watchHub.broadcastEvent(event);
              },
            }
          : {}),
      });

      let anyDeleted = false;
      let anyOutboxBackpressure = false;
      let anyRetry = false;
      let anyRetiredBlob = false;
      for (const res of results) {
        if (!res.ok) {
          if (res.code === "RETRY") anyRetry = true;
          else if (res.code === "OVERLOADED" && res.reason === "OUTBOX_BACKPRESSURE") {
            anyOutboxBackpressure = true;
          }
          continue;
        }
        if (res.deleted) {
          anyDeleted = true;
          if (res.previous !== null && res.previous.isBlobRef()) {
            anyRetiredBlob = true;
          }
        }
      }

      if (anyRetry) {
        this.maybeRecoverStalledSplit(resolvedTable);
      }
      if (anyRetiredBlob) {
        await this.scheduleBlobGcIfNeeded();
      }
      if (anyOutboxBackpressure) {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
      } else if (anyDeleted && this.core.outboxEnabled()) {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
      }
      if (anyDeleted) {
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await Promise.all(results.map((r) => this.hydrateWireRm(r)));
    } finally {
      finish();
    }
  }

  async rmRange(
    startBound: Uint8Array,
    endBound: Uint8Array | null,
    limit: number,
    table?: string,
    issuedAt?: number,
    recordOutbox?: boolean,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<WireRmRangeResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const parsedStart = Cursor.fromBytes(startBound);
      const parsedEnd = endBound !== null ? Cursor.fromBytes(endBound) : null;
      this.load.record(nowMs);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }
      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const hasActiveWatchers = this.watchHub.activeCount() > 0;
      const result = this.core.rmRange(parsedStart, parsedEnd, limit, {
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
        maxOutboxRows: this.config.maxOutboxRows,
        nowMs,
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog: this.isWatchLogActive(nowMs),
        blobRetireGraceMs: this.blobRetireGraceMs,
        ...(hasActiveWatchers
          ? {
              onCommittedEvent: (event) => {
                this.watchHub.broadcastEvent(event);
              },
            }
          : {}),
      });
      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
        return toWireRmRangeResult(result);
      }
      if (!result.ok && result.code === "OVERLOADED" && result.reason === "OUTBOX_BACKPRESSURE") {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        return toWireRmRangeResult(result);
      }
      if (result.ok && result.deleted > 0) {
        await this.scheduleBlobGcIfNeeded();
        if (this.core.outboxEnabled()) {
          await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      return toWireRmRangeResult(result);
    } finally {
      finish();
    }
  }

  async dropShard(): Promise<WireDropShardResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const result = this.core.dropShard(nowMs);
      if (!result.ok) {
        const tbl = this.core.tableName();
        this.maybeRecoverStalledSplit(tbl);
        return toWireDropShardResult(result);
      }
      this.scheduledTtlDeadlineMs = null;
      this.scheduledDrainerWakeAtMs = null;
      this.knownSingleGroup = null;
      await Promise.all([
        this.alarms.reapTtl.cancel().catch(() => undefined),
        this.cancelRecoverSplitAlarm(),
        this.alarms.wakeDrainer.cancel().catch(() => undefined),
      ]);
      if (this.core.pendingBlobGcCount() > 0) {
        await this.runBlobGc(nowMs).catch(async () => {
          await this.scheduleBlobGcIfNeeded();
        });
      }
      return toWireDropShardResult(result);
    } finally {
      finish();
    }
  }

  async scanPage(
    cursor: Uint8Array,
    endBound: Uint8Array | null,
    limit: number,
    issuedAt?: number,
    table?: string,
    traceScanId?: number,
    direction: ScanDirection = "asc",
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<WireScanPageResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const parsedCursor = Cursor.fromBytes(cursor);
      const parsedEndBound = endBound !== null ? Cursor.fromBytes(endBound) : null;
      const moved = this.core.movedForScan(parsedCursor, parsedEndBound, direction);
      if (moved !== null) {
        if (traceScanId !== undefined) {
          KEYSTONE_TRACE.emit(
            "keystone-shard",
            direction === "desc" ? "desc_scan_moved" : "scan_moved",
            {
              scanId: traceScanId,
              shardId: this.ctx.id.toString(),
              rightShardId: moved.rightShardId,
            },
          );
        }
        return toWireScanPageResult(moved);
      }
      this.load.record(nowMs);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const result = this.core.scanPage(
        parsedCursor,
        parsedEndBound,
        limit,
        direction,
        traceScanId,
        nowMs,
      );
      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return await this.hydrateWireScanPage(result);
    } finally {
      finish();
    }
  }

  async countRange(
    cursor: Uint8Array,
    endBound: Uint8Array | null,
    issuedAt?: number,
    table?: string,
    traceCountId?: number,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): Promise<WireCountRangeResult> {
    const finish = this.routing.begin("inbound");
    const nowMs = Date.now();
    try {
      const parsedCursor = Cursor.fromBytes(cursor);
      const moved = this.core.movedFor(parsedCursor);
      if (moved !== null) {
        if (traceCountId !== undefined) {
          KEYSTONE_TRACE.emit("keystone-shard", "count_step", {
            countId: traceCountId,
            shardId: this.ctx.id.toString(),
            moved: true,
            count: 0,
          });
        }
        return toWireCountRangeResult(moved);
      }
      this.load.record(nowMs);
      if (this.isLate(issuedAt, nowMs)) {
        await this.maybeScheduleRpsSplit(nowMs, table);
        return overloadedResponse("QUEUE_LATENESS");
      }

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction, colocationDepth);
      const result = this.core.countRange(
        parsedCursor,
        endBound !== null ? Cursor.fromBytes(endBound) : null,
        traceCountId,
        nowMs,
      );
      if (!result.ok && result.code === "RETRY") {
        this.maybeRecoverStalledSplit(resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return toWireCountRangeResult(result);
    } finally {
      finish();
    }
  }

  // Step 2a (logical copy / local dev fallback): idempotent restore on R.
  async applySplitCopy(
    payload: WireSplitCopyPayload,
    table: string,
    splitId?: string,
    durabilitySlice?: RightShardSlice,
    hadActiveWatchers?: boolean,
  ): Promise<{
    readonly applied: boolean;
    readonly matches: boolean;
    readonly versionClock: number;
    readonly claimedByRight: ClaimedByRight;
  }> {
    const decoded = fromWireSplitCopyPayload(payload);
    const outcome = this.core.applySplitCopy(decoded, table);
    if (outcome.applied || outcome.matches) {
      if (hadActiveWatchers === true) {
        // Keep keystone_watch_log active on R during the split handoff grace window so writes
        // landing on R before watchers reconnect never trigger spurious resync_required.
        this.watchActiveUntilMs = Math.max(
          this.watchActiveUntilMs,
          Date.now() + WATCH_LOG_GRACE_MS,
        );
      }
      const imported = await this.shard.importRightSlice({
        splitId: splitId ?? this.ctx.id.toString(),
        splitPoint: decoded.lo,
        slice: durabilitySlice ?? {
          calls: [],
          memos: [],
          outbox: [],
          outboxNextVersion: null,
          socketEvents: [],
        },
      });
      this.scheduledTtlDeadlineMs = null;
      const importedTtl = this.core.nextTtlDeadlineMs();
      if (importedTtl !== null) {
        await this.ensureTtlReapScheduled(importedTtl);
      }
      this.scheduledBlobGcAtMs = null;
      await this.scheduleBlobGcIfNeeded();
      return { ...outcome, claimedByRight: imported.claimedByRight };
    }
    return { ...outcome, claimedByRight: EMPTY_CLAIMED_BY_RIGHT };
  }

  // Step 2b (native snapshot path): schedule restore on next session and abort.
  async restoreFromSnapshot(snapshot: unknown, table: string): Promise<boolean> {
    if (this.core.meta().status !== "unused") {
      return false;
    }
    this.core.setTableName(TableName.parse(table));
    const storage = asSnapshotStorage(this.ctx.storage);
    if (storage.onNextSessionRestore === undefined) {
      return false;
    }
    await storage.onNextSessionRestore(snapshot);
    this.ctx.abort("keystone-snapshot-restore");
    return true;
  }

  // Step 2c (native snapshot settle): R drops keys < mid, delegates Durability state
  // partitioning & TTL alarm re-derivation to DurabilityShard, and returns claimedByRight.
  async settleSnapshot(
    table: string,
    expectedLo?: Uint8Array,
    splitId?: string,
    hadActiveWatchers?: boolean,
  ): Promise<{
    readonly settled: boolean;
    readonly versionClock: number;
    readonly claimedByRight: ClaimedByRight;
  }> {
    const parsedLo = expectedLo !== undefined ? OrderedTerm.parse(expectedLo) : undefined;
    const result = this.core.settleFromSnapshot(parsedLo, table, { skipDurabilitySettle: true });
    if (result.settled) {
      if (hadActiveWatchers === true) {
        this.watchActiveUntilMs = Math.max(
          this.watchActiveUntilMs,
          Date.now() + WATCH_LOG_GRACE_MS,
        );
      }
      const splitPoint = result.splitKey ?? parsedLo ?? OrderedTerm.EMPTY;
      const shardSettled = await this.shard.settleRight({
        splitId: splitId ?? this.ctx.id.toString(),
        splitPoint,
      });
      this.scheduledTtlDeadlineMs = null;
      const settledTtl = this.core.nextTtlDeadlineMs();
      if (settledTtl !== null) {
        await this.ensureTtlReapScheduled(settledTtl);
      }
      this.scheduledBlobGcAtMs = null;
      await this.scheduleBlobGcIfNeeded();
      return {
        settled: true,
        versionClock: result.versionClock,
        claimedByRight: shardSettled.claimedByRight,
      };
    }
    return {
      settled: false,
      versionClock: result.versionClock,
      claimedByRight: EMPTY_CLAIMED_BY_RIGHT,
    };
  }

  private async ensureTtlReapScheduled(deadlineMs: number): Promise<void> {
    const coalesceMs = this.config.ttlAlarmCoalesceMs;
    const nowMs = Date.now();
    // Never trust a cached deadline that is already due/overdue: its alarm may have already
    // fired or be settling, so re-check durable state.
    if (this.scheduledTtlDeadlineMs !== null && this.scheduledTtlDeadlineMs <= nowMs) {
      this.scheduledTtlDeadlineMs = null;
    }
    if (this.scheduledTtlDeadlineMs === null) {
      // Cold / post-hibernation wake: inspect the already-armed durability_alarms row first.
      // If an alarm is already pending in the future within the coalesce window, hydrate RAM
      // cache and skip both durability_alarms writes and synchronous AlarmManager CRDB updates.
      const persisted = this.persistedReapAlarmMs(nowMs);
      if (persisted !== null && persisted <= deadlineMs + coalesceMs) {
        this.scheduledTtlDeadlineMs = persisted;
        return;
      }
      const earliest = this.core.nextTtlDeadlineMs();
      const effectiveDeadline = earliest !== null ? Math.min(earliest, deadlineMs) : deadlineMs;
      const target = Math.max(nowMs, effectiveDeadline);
      try {
        await this.alarms.reapTtl(target);
        this.scheduledTtlDeadlineMs = target;
      } catch (err) {
        this.scheduledTtlDeadlineMs = null;
        throw err;
      }
      return;
    }
    // Never pull an already-armed alarm earlier by less than ttlAlarmCoalesceMs so TTL writes
    // stay off AlarmManager's synchronous CockroachDB write path. Lazy expiry on read still
    // enforces exact-millisecond visibility.
    if (this.scheduledTtlDeadlineMs <= deadlineMs + coalesceMs) {
      return;
    }
    const target = Math.max(nowMs, deadlineMs);
    try {
      await this.alarms.reapTtl(target);
      this.scheduledTtlDeadlineMs = target;
    } catch (err) {
      this.scheduledTtlDeadlineMs = null;
      throw err;
    }
  }

  async reapExpired(nowMs?: number): Promise<{
    readonly reapedCount: number;
    readonly nextDeadlineMs: number | null;
    readonly hasMore: boolean;
  }> {
    return this.runTtlReap(nowMs);
  }

  private async runTtlReap(nowMs?: number): Promise<{
    readonly reapedCount: number;
    readonly nextDeadlineMs: number | null;
    readonly hasMore: boolean;
  }> {
    const effectiveNow = nowMs ?? Date.now();
    this.ttlReapInFlight = true;
    this.scheduledTtlDeadlineMs = null;
    try {
      const recordWatchLog = this.isWatchLogActive(effectiveNow);
      const outcome = this.core.reapExpired(effectiveNow, this.config.ttlReapBatchSize, {
        watchLogMaxRows: this.config.watchLogMaxRows,
        recordWatchLog,
        blobRetireGraceMs: this.blobRetireGraceMs,
      });
      if (this.watchHub.activeCount() > 0) {
        for (const entry of outcome.reaped) {
          this.watchHub.broadcastEvent(entry);
        }
      }
      if (outcome.reaped.length > 0) {
        await this.scheduleBlobGcIfNeeded();
        const table = this.core.tableName();
        if (this.core.outboxEnabled()) {
          await this.maybeNotifyOutboxDrainer(effectiveNow, table, false);
        }
        this.maybeScheduleStatsReport(effectiveNow, table);
      }
      if (outcome.hasMore) {
        await this.alarms.reapTtl(effectiveNow);
        this.scheduledTtlDeadlineMs = effectiveNow;
      } else if (outcome.nextDeadlineMs !== null) {
        const nextTarget = Math.max(effectiveNow, outcome.nextDeadlineMs);
        await this.alarms.reapTtl(nextTarget);
        this.scheduledTtlDeadlineMs = nextTarget;
      }
      return {
        reapedCount: outcome.reaped.length,
        nextDeadlineMs: outcome.nextDeadlineMs,
        hasMore: outcome.hasMore,
      };
    } finally {
      this.ttlReapInFlight = false;
    }
  }

  // Hibernatable WebSocket endpoint for split-safe key/prefix subscriptions.
  override async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname !== "/watch") {
      return new Response("Not Found", { status: 404 });
    }
    const upgradeHeader = request.headers.get("Upgrade");
    if (upgradeHeader === null || upgradeHeader.toLowerCase() !== "websocket") {
      return new Response("Expected Upgrade: websocket", { status: 426 });
    }

    const table = url.searchParams.get("table") ?? undefined;
    const jurisdiction = url.searchParams.get("jurisdiction") ?? undefined;
    const colocationDepthParam = url.searchParams.get("colocationDepth");
    let parsedColocationDepth: number | null = null;
    if (colocationDepthParam !== null && colocationDepthParam.length > 0) {
      if (!/^\d+$/.test(colocationDepthParam)) {
        return new Response("Invalid colocationDepth", { status: 400 });
      }
      parsedColocationDepth = ColocationDepth.parse(Number.parseInt(colocationDepthParam, 10));
    }
    const prefixHex = url.searchParams.get("prefixHex") ?? "";
    const endHexParam = url.searchParams.get("endHex");
    const endHex = endHexParam !== null && endHexParam.length > 0 ? endHexParam : null;
    const afterVersionParam = url.searchParams.get("afterVersion");

    let prefixStart: OrderedTerm;
    let prefixEnd: Cursor | null;
    let parsedAfterVersion: LamportVersion | null = null;
    try {
      prefixStart = prefixHex.length > 0 ? OrderedTerm.fromHex(prefixHex) : OrderedTerm.EMPTY;
      prefixEnd = endHex !== null ? Cursor.fromHex(endHex) : null;
      if (prefixEnd !== null && !prefixStart.lt(prefixEnd)) {
        return new Response("Invalid watch range: endHex must be greater than prefixHex", {
          status: 400,
        });
      }
      if (afterVersionParam !== null && afterVersionParam.length > 0) {
        if (!/^\d+$/.test(afterVersionParam)) {
          return new Response("Invalid afterVersion", { status: 400 });
        }
        const parsedAfter = Number.parseInt(afterVersionParam, 10);
        if (!Number.isSafeInteger(parsedAfter) || parsedAfter < 0) {
          return new Response("Invalid afterVersion", { status: 400 });
        }
        parsedAfterVersion = LamportVersion.parse(parsedAfter);
      }
    } catch {
      return new Response("Invalid watch hex bounds", { status: 400 });
    }

    this.ensureRootIfUnused(table, jurisdiction, parsedColocationDepth);
    if (this.core.isUnsettledSnapshot() || this.core.meta().status === "unused") {
      return new Response("Shard not ready", { status: 503 });
    }

    const meta = this.core.meta();
    if (prefixEnd !== null && prefixEnd.lte(meta.lo)) {
      return new Response("Watch range does not overlap shard bounds", { status: 400 });
    }

    const pair = new WebSocketPair();
    const clientSocket = pair[0];
    const serverSocket = pair[1];
    this.ctx.acceptWebSocket(serverSocket, [WATCH_SOCKET_TAG]);

    const shardId = this.ctx.id.toString();
    const moved = this.core.movedFor(prefixStart);
    if (moved !== null) {
      this.watchHub.sendFrame(serverSocket, {
        type: "moved",
        shardId,
        splitKeyHex: moved.splitKey.toHex(),
        rightShardId: moved.rightShardId,
      });
      serverSocket.close(1000, "MOVED");
      return new Response(null, { status: 101, webSocket: clientSocket });
    }

    // Activate watch-log recording (and flush any idle compaction fence) before handing out
    // ready.currentVersion or replaying events.
    this.watchActiveUntilMs = Date.now() + WATCH_LOG_GRACE_MS;
    this.core.markWatchActive();

    let lastVersion = this.core.versionClock();
    if (parsedAfterVersion !== null) {
      const replay = this.core.readWatchLogSince(
        parsedAfterVersion,
        prefixStart,
        prefixEnd,
        this.config.watchLogMaxRows,
      );
      if (replay.compacted) {
        this.watchHub.register(serverSocket, {
          prefixHex,
          endHex,
          lastVersion: replay.currentVersion,
        });
        this.watchHub.sendFrame(serverSocket, {
          type: "resync_required",
          shardId,
          currentVersion: replay.currentVersion,
          reason: "compacted",
          hiHex: meta.hi !== null ? meta.hi.toHex() : null,
          rightShardId: meta.rightShardId,
        });
        return new Response(null, { status: 101, webSocket: clientSocket });
      }
      this.watchHub.sendFrame(serverSocket, {
        type: "ready",
        shardId,
        loHex: meta.lo.toHex(),
        hiHex: meta.hi !== null ? meta.hi.toHex() : null,
        rightShardId: meta.rightShardId,
        currentVersion: replay.currentVersion,
      });
      // Clamp lastVersion to replay.currentVersion so a stale/ahead afterVersion can
      // never cause this shard to drop future live events.
      lastVersion = LamportVersion.parse(Math.min(parsedAfterVersion, replay.currentVersion));
      for (const ev of replay.events) {
        const hydrated = ev.value !== null ? await this.hydrateValue(ev.value) : null;
        this.watchHub.sendFrame(serverSocket, {
          type: "event",
          shardId,
          keyHex: ev.key.toHex(),
          op: ev.op,
          version: ev.version,
          value: hydrated !== null ? hydrated.decode() : null,
          ...(ev.expiresAtMs !== null ? { expiresAtMs: ev.expiresAtMs } : {}),
        });
        if (ev.version > lastVersion) {
          lastVersion = ev.version;
        }
      }
      this.watchHub.register(serverSocket, {
        prefixHex,
        endHex,
        lastVersion,
      });
      return new Response(null, { status: 101, webSocket: clientSocket });
    }

    this.watchHub.register(serverSocket, {
      prefixHex,
      endHex,
      lastVersion,
    });
    this.watchHub.sendFrame(serverSocket, {
      type: "ready",
      shardId,
      loHex: meta.lo.toHex(),
      hiHex: meta.hi !== null ? meta.hi.toHex() : null,
      rightShardId: meta.rightShardId,
      currentVersion: lastVersion,
    });
    return new Response(null, { status: 101, webSocket: clientSocket });
  }

  override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    this.watchHub.handleMessage(ws, message);
  }

  override webSocketClose(ws: WebSocket, code: number, reason: string): void {
    this.watchActiveUntilMs = Date.now() + WATCH_LOG_GRACE_MS;
    this.watchHub.handleClose(ws, code, reason);
  }

  override webSocketError(ws: WebSocket): void {
    this.watchActiveUntilMs = Date.now() + WATCH_LOG_GRACE_MS;
    this.watchHub.handleError(ws);
  }

  override async alarm(info?: AlarmInvocationInfo): Promise<void> {
    if (this.core.isUnsettledSnapshot()) {
      return;
    }
    await this.shard.alarm(info);
  }

  private maybeRecoverStalledSplit(table: TableName): void {
    const status = this.core.meta().status;
    if (status === "splitting") {
      if (this.activeSplit !== null) return;
      this.ctx.waitUntil(
        this.executeSplit(undefined, "size", table, true).catch(() => {
          // Best-effort eager recovery; the durable `recoverSplit` alarm will retry.
        }),
      );
      return;
    }
    if (status === "merging") {
      if (this.activeMerge !== null) return;
      this.ctx.waitUntil(
        this.executeMergeRight(table).catch(() => {
          // Best-effort eager recovery; the durable `recoverSplit` alarm will retry.
        }),
      );
    }
  }

  private async cancelRecoverSplitAlarm(): Promise<void> {
    if (this.recoverSplitInFlight) return;
    try {
      await this.alarms.recoverSplit.cancel();
    } catch {
      // Best-effort; if alarm fires while status !== 'splitting' | 'merging', handler is a 0-write no-op.
    }
  }

  // Zero-Copy Empty-Shard Reclamation RPC (Phase 1 on right shard R):
  // atomically retires R if and only if it holds 0 KV rows, 0 outbox rows, and 0 blob GC rows.
  async retireIfEmpty(
    expectedLo: Uint8Array,
    leftShardId: string,
  ): Promise<
    | { readonly retired: false }
    | {
        readonly retired: true;
        readonly newHi: Uint8Array | null;
        readonly newRightShardId: string | null;
        readonly rightVersionClock: number;
      }
  > {
    const outcome = this.core.retireIfEmpty(
      OrderedTerm.parse(expectedLo),
      ShardId.parse(leftShardId),
    );
    if (!outcome.retired) {
      return { retired: false };
    }
    await Promise.all([
      this.alarms.reapTtl.cancel().catch(() => undefined),
      this.alarms.wakeDrainer.cancel().catch(() => undefined),
      this.alarms.gcBlobs.cancel().catch(() => undefined),
    ]);
    return {
      retired: true,
      newHi: outcome.newHi !== null ? outcome.newHi.toBytes() : null,
      newRightShardId: outcome.newRightShardId,
      rightVersionClock: outcome.rightVersionClock,
    };
  }

  // Zero-Copy Empty-Shard Reclamation RPC (on left shard L):
  // absorbs its immediate right sibling R if R is empty, copying 0 rows.
  async mergeRightNow(table?: string): Promise<WireMergeNotice | null> {
    return await this.executeMergeRight(table);
  }

  private async executeMergeRight(table?: string): Promise<WireMergeNotice | null> {
    if (this.activeMerge !== null) {
      return this.activeMerge;
    }
    const run = this.runMergeRightOnce(table);
    this.activeMerge = run;
    try {
      return await run;
    } finally {
      if (this.activeMerge === run) {
        this.activeMerge = null;
      }
    }
  }

  private async runMergeRightOnce(table?: string): Promise<WireMergeNotice | null> {
    if (this.core.isUnsettledSnapshot()) {
      return null;
    }
    const resolvedTable = this.resolveTableName(table);
    const jurisdiction = this.core.jurisdiction();
    const shardNs = this.shardNamespace(jurisdiction);
    const meta = this.core.meta();

    let rightShardId: ShardId;
    let rightLo: OrderedTerm;

    if (meta.status === "merging") {
      if (meta.hi === null || meta.rightShardId === null) {
        this.core.abortMerge();
        await this.cancelRecoverSplitAlarm();
        return null;
      }
      if (!this.recoverSplitInFlight) {
        try {
          await this.alarms.recoverSplit(Date.now() + SPLIT_RECOVERY_ALARM_MS);
        } catch {
          // Best-effort; recovery alarm may already be armed.
        }
      }
      rightShardId = meta.rightShardId;
      rightLo = meta.hi;
    } else if (meta.status === "active") {
      if (meta.hi === null || meta.rightShardId === null) {
        return null;
      }
      // Arm durable recovery alarm BEFORE entering `merging` (proved in spec/keystone-merge.spock).
      await this.alarms.recoverSplit(Date.now() + SPLIT_RECOVERY_ALARM_MS);
      const began = this.core.beginMerge();
      if (began === null) {
        await this.cancelRecoverSplitAlarm();
        return null;
      }
      rightShardId = began.rightShardId;
      rightLo = began.rightLo;
    } else {
      return null;
    }

    let retired:
      | { readonly retired: false }
      | {
          readonly retired: true;
          readonly newHi: Uint8Array | null;
          readonly newRightShardId: string | null;
          readonly rightVersionClock: number;
        };
    try {
      const rightStub = shardNs.get(shardNs.idFromString(rightShardId));
      retired = await rightStub.retireIfEmpty(rightLo.toBytes(), this.ctx.id.toString());
    } catch {
      // Transient RPC error: keep `merging` + armed `recoverSplit` alarm so recovery finishes or aborts safely.
      return null;
    }

    if (!retired.retired) {
      this.core.abortMerge();
      await this.cancelRecoverSplitAlarm();
      return null;
    }

    const notice = this.core.commitMerge(
      rightShardId,
      retired.newHi !== null ? OrderedTerm.parse(retired.newHi) : null,
      retired.newRightShardId !== null ? ShardId.parse(retired.newRightShardId) : null,
      LamportVersion.parse(retired.rightVersionClock),
    );
    await this.cancelRecoverSplitAlarm();
    if (notice === null) {
      return null;
    }

    const nowMs = Date.now();
    const leftStats = this.core.nextStatsReport(this.effectiveBytes(), this.load.rps(nowMs), nowMs);
    this.dirtyOpsSinceReport = 0;
    this.lastStatsReportAt = nowMs;
    const wireNotice = toWireMergeNotice({ ...notice, leftStats });

    try {
      const router = this.routerNamespace(jurisdiction).getByName(
        KeystoneRouterCore.nameFor(resolvedTable),
      );
      await router.applyMergeNotice(wireNotice, resolvedTable, jurisdiction);
    } catch {
      // Fall back to durable at-least-once router cleanup job on transient router failure.
      try {
        await this.jobs.notifyRouterMerge({
          id: `notify-merge:${resolvedTable}:${notice.retiredShardId}`,
          payload: {
            sourceShardId: this.ctx.id.toString(),
            table: resolvedTable,
            jurisdiction,
            retiredShardId: notice.retiredShardId,
            mergedKeyHex: notice.mergedKey.toHex(),
            newHiHex: notice.newHi !== null ? notice.newHi.toHex() : null,
            leftStats: serializeStatsReport(leftStats),
          },
        });
      } catch (err) {
        if (
          !(err instanceof DuplicateDurableCallError) &&
          !(err instanceof DuplicateDurablePayloadError)
        ) {
          throw err;
        }
      }
    }

    return wireNotice;
  }

  async splitNow(explicitMid?: Uint8Array, table?: string): Promise<WireSplitNotice | null> {
    const outcome = await this.executeSplit(explicitMid, "manual", table);
    return outcome.notice;
  }

  private async executeSplit(
    explicitMid: Uint8Array | undefined,
    trigger: SplitTrigger,
    table?: string,
    throwOnNoticeFailure = false,
  ): Promise<{ readonly notice: WireSplitNotice | null; readonly copyFailed: boolean }> {
    if (this.activeSplit !== null) {
      return this.activeSplit;
    }
    const run = this.runSplitOnce(explicitMid, trigger, table, throwOnNoticeFailure);
    this.activeSplit = run;
    this.knownSingleGroup = null;
    try {
      return await run;
    } finally {
      if (this.activeSplit === run) {
        this.activeSplit = null;
      }
    }
  }

  private async runSplitOnce(
    explicitMid: Uint8Array | undefined,
    trigger: SplitTrigger,
    table?: string,
    throwOnNoticeFailure = false,
  ): Promise<{ readonly notice: WireSplitNotice | null; readonly copyFailed: boolean }> {
    if (this.core.isUnsettledSnapshot()) {
      return { notice: null, copyFailed: false };
    }
    const resolvedTable = this.resolveTableName(table);
    const jurisdiction = this.core.jurisdiction();
    const shardNs = this.shardNamespace(jurisdiction);
    const current = this.core.meta();
    let payload: SplitCopyPayload | null = null;
    let rightShardId: ShardId;

    if (current.status === "splitting" && current.split !== null) {
      // Crash recovery: ensure recovery alarm remains armed in case this recovery crashes too,
      // then rebuild payload from frozen [mid, hi) and finish the split.
      if (!this.recoverSplitInFlight) {
        try {
          await this.alarms.recoverSplit(Date.now() + SPLIT_RECOVERY_ALARM_MS);
        } catch {
          // Best-effort; recoverSplit may already be armed from beginSplit.
        }
      }
      const splitMid = current.split.mid;
      rightShardId = current.split.rightShardId;
      const rightEntries = this.core.rawEntriesFrom(splitMid);
      const rightOutbox = this.core
        .readOutbox(Number.MAX_SAFE_INTEGER)
        .filter((ev) => ev.key.gte(splitMid));
      const rightBlobGc = this.core.retiredBlobGcForOutbox(rightOutbox);
      payload = {
        lo: splitMid,
        hi: current.hi,
        rightShardId: current.rightShardId,
        entries: rightEntries,
        jurisdiction,
        colocationDepth: this.core.colocationDepth(),
        versionClock: this.core.versionClock(),
        outboxEnabled: this.core.outboxEnabled(),
        outbox: rightOutbox,
        ...(rightBlobGc.length > 0 ? { blobGc: rightBlobGc } : {}),
      };
    } else if (current.status === "active") {
      if (this.core.rowCount() < MIN_SPLIT_ROWS) {
        return { notice: null, copyFailed: false };
      }
      rightShardId = ShardId.fromDoId(shardNs.newUniqueId());
      const colocationDepth = this.core.colocationDepth();
      const chosenMid =
        explicitMid !== undefined
          ? OrderedTerm.parse(explicitMid)
          : trigger === "rps"
            ? (this.load.pickHotKeySplitPoint(current.lo, current.hi, colocationDepth) ?? undefined)
            : undefined;
      // Arm durable crash-recovery alarm BEFORE persisting status='splitting' so a crash/eviction
      // during splitNow() or exhausted jobs.split can never permanently wedge the shard!
      await this.alarms.recoverSplit(Date.now() + SPLIT_RECOVERY_ALARM_MS);
      payload = this.core.beginSplit(rightShardId, chosenMid);
      if (payload === null) {
        await this.cancelRecoverSplitAlarm();
        return { notice: null, copyFailed: false };
      }
    } else {
      return { notice: null, copyFailed: false };
    }

    const rightId = shardNs.idFromString(rightShardId);
    this.shard.beginSplit(rightShardId);
    const copied = await this.copyToRightShard(
      shardNs,
      rightId,
      payload,
      resolvedTable,
      rightShardId,
    );
    if (!copied.ok) {
      this.core.abortSplit(rightShardId);
      this.shard.abortSplit(rightShardId);
      await this.cancelRecoverSplitAlarm();
      // If reapTtl fired during splitting and cleared its alarm because all remaining TTL rows
      // were in the frozen [mid, hi) half, re-arm it now that [mid, hi) is active again.
      this.scheduledTtlDeadlineMs = null;
      const restoredTtl = this.core.nextTtlDeadlineMs();
      if (restoredTtl !== null) {
        try {
          await this.ensureTtlReapScheduled(restoredTtl);
        } catch {
          // Best-effort during abort; split retry / next write will reconcile.
        }
      }
      return { notice: null, copyFailed: true };
    }

    const notice = this.core.commitSplit(rightShardId);
    if (notice !== null) {
      const nowMs = Date.now();
      // Use R's initial versionClock (the beginSplit clock when [mid, hi) froze) rather than
      // L's post-write commitSplit clock, because concurrent left-half writes during copyToRightShard
      // advance L's version_clock ahead of R!
      const resumeVersion =
        copied.rightInitVersion ?? notice.splitVersion ?? this.core.versionClock();
      this.watchHub.broadcastSplit(notice.splitKey, notice.rightShardId, resumeVersion);
      await this.shard.commitLeft({
        splitId: rightShardId,
        splitPoint: notice.splitKey,
        claimedByRight: copied.claimedByRight,
      });
      await this.cancelRecoverSplitAlarm();
      this.scheduledTtlDeadlineMs = null;
      const leftTtl = this.core.nextTtlDeadlineMs();
      if (leftTtl !== null) {
        try {
          await this.ensureTtlReapScheduled(leftTtl);
        } catch {
          // commitLeft already reconciled durability_alarms for surviving left rows.
        }
      }
      this.load.resetHotKeys();
      const leftStats = this.core.nextStatsReport(
        this.effectiveBytes(),
        this.load.rps(nowMs),
        nowMs,
      );
      let rightPayloadBytes = 0;
      for (const entry of payload.entries) {
        rightPayloadBytes += entry.key.byteLength + entry.value.byteLength;
      }
      const rightStats: ShardStatsReport = {
        shardId: rightShardId,
        lo: payload.lo,
        hi: payload.hi,
        status: "active",
        rowCount: payload.entries.length,
        liveBytes: rightPayloadBytes,
        rps: 0,
        epoch: StatsEpoch.ZERO,
        seq: StatsSeq.ZERO,
        updatedAtMs: nowMs,
      };
      this.dirtyOpsSinceReport = 0;
      this.lastStatsReportAt = nowMs;
      if (this.core.outboxEnabled()) {
        await this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
      }
      await this.enqueueRouterNotice(
        notice.splitKey,
        notice.rightShardId,
        resolvedTable,
        jurisdiction,
        leftStats,
        rightStats,
        throwOnNoticeFailure,
      );
      return {
        notice: toWireSplitNotice({
          splitKey: notice.splitKey,
          rightShardId: notice.rightShardId,
          leftStats,
          rightStats,
        }),
        copyFailed: false,
      };
    }
    return { notice: null, copyFailed: false };
  }

  private async enqueueRouterNotice(
    splitKey: OrderedTerm,
    rightShardId: string,
    table: string,
    jurisdiction: Jurisdiction | null,
    leftStats: ShardStatsReport,
    rightStats?: ShardStatsReport,
    throwOnError = false,
  ): Promise<void> {
    try {
      await this.jobs.notifyRouter({
        id: `notice:${table}:${rightShardId}`,
        payload: {
          sourceShardId: this.ctx.id.toString(),
          table,
          jurisdiction,
          splitKeyHex: splitKey.toHex(),
          rightShardId,
          leftStats: serializeStatsReport(leftStats),
          ...(rightStats !== undefined ? { rightStats: serializeStatsReport(rightStats) } : {}),
        },
      });
    } catch (err) {
      if (err instanceof DuplicateDurableCallError || err instanceof DuplicateDurablePayloadError) {
        return;
      }
      if (throwOnError) throw err;
      // Manual split callers still receive the notice directly; MOVED & reportStats self-heal.
    }
  }

  private async copyToRightShard(
    shardNs: DurableObjectNamespace<KeystoneShardDO>,
    rightId: DurableObjectId,
    payload: SplitCopyPayload,
    table: string,
    splitId: string,
  ): Promise<{
    readonly ok: boolean;
    readonly rightInitVersion: LamportVersion | null;
    readonly claimedByRight: ClaimedByRight;
  }> {
    const hadActiveWatchers = this.isWatchLogActive(Date.now());
    const storage = asSnapshotStorage(this.ctx.storage);
    if (storage.snapshot !== undefined) {
      try {
        const snapshot = await storage.snapshot();
        const restoreStub = shardNs.get(rightId);
        let restoreAttempted = true;
        try {
          const accepted = await restoreStub.restoreFromSnapshot(snapshot, table);
          if (!accepted) {
            restoreAttempted = false;
          }
        } catch {
          // ctx.abort() closes the restore RPC so R wakes on the restored snapshot.
        }
        if (restoreAttempted) {
          const settleStub = shardNs.get(rightId);
          const settled = await settleStub.settleSnapshot(
            table,
            payload.lo.toBytes(),
            splitId,
            hadActiveWatchers,
          );
          if (settled.settled) {
            return {
              ok: true,
              rightInitVersion: LamportVersion.parse(settled.versionClock),
              claimedByRight: settled.claimedByRight,
            };
          }
        }
      } catch {
        // Local workerd does not implement snapshots yet; fall back to logical copy.
      }
    }

    try {
      const durabilitySlice = this.shard.exportRightSlice({ splitId, splitPoint: payload.lo });
      const stub = shardNs.get(rightId);
      const outcome = await stub.applySplitCopy(
        toWireSplitCopyPayload(payload),
        table,
        splitId,
        durabilitySlice,
        hadActiveWatchers,
      );
      if (outcome.applied || outcome.matches) {
        return {
          ok: true,
          rightInitVersion: LamportVersion.parse(outcome.versionClock),
          claimedByRight: outcome.claimedByRight,
        };
      }
      return { ok: false, rightInitVersion: null, claimedByRight: EMPTY_CLAIMED_BY_RIGHT };
    } catch {
      return { ok: false, rightInitVersion: null, claimedByRight: EMPTY_CLAIMED_BY_RIGHT };
    }
  }

  private async maybeOffloadValue(
    value: EncodedValue,
    table: TableName,
    nowMs: number,
  ): Promise<{ readonly stored: EncodedValue; readonly r2Key: string | null }> {
    const bucket = this.env.KEYSTONE_BLOBS;
    if (
      bucket === undefined ||
      this.blobThresholdBytes === null ||
      value.byteLength < this.blobThresholdBytes
    ) {
      return { stored: value, r2Key: null };
    }
    const rawBytes = value.toBytes();
    const r2Key = `ks-blob/${encodeURIComponent(table)}/${crypto.randomUUID()}`;
    const digest = await sha256Hex(rawBytes);
    const pendingDeleteAt = nowMs + this.blobPendingTtlMs;
    // Crash-safe 2-phase write (proved in spec/keystone-blobs.spock):
    // 1) Durably record pending GC intent + arm gcBlobs BEFORE uploading to R2
    // 2) Upload bytes to R2
    // 3) Commit BlobRef into keystone_kv and delete pending intent in one SQLite tx
    this.core.recordPendingBlob(r2Key, pendingDeleteAt);
    await this.ensureBlobGcScheduled(pendingDeleteAt);
    await bucket.put(r2Key, rawBytes);
    return {
      stored: EncodedValue.fromBlobRef({
        key: r2Key,
        size: rawBytes.byteLength,
        sha256: digest,
      }),
      r2Key,
    };
  }

  private async hydrateValue(value: EncodedValue): Promise<EncodedValue> {
    const ref = value.asBlobRef();
    if (ref === null) return value;
    const bucket = this.env.KEYSTONE_BLOBS;
    if (bucket === undefined) {
      throw new Error(
        `KeystoneShardDO cannot read offloaded blob ${ref.key}: KEYSTONE_BLOBS R2 bucket is not bound`,
      );
    }
    const obj = await bucket.get(ref.key);
    if (obj === null) {
      throw new Error(`KeystoneShardDO missing offloaded R2 blob: ${ref.key}`);
    }
    return EncodedValue.parse(new Uint8Array(await obj.arrayBuffer()));
  }

  private async hydrateWireGet(result: ShardGetResult): Promise<WireGetResult> {
    if (result.ok && result.found && result.value.isBlobRef()) {
      const value = await this.hydrateValue(result.value);
      return toWireGetResult({ ...result, value });
    }
    return toWireGetResult(result);
  }

  private async hydrateWirePut(
    result: ShardPutResult,
    knownInlineValue?: EncodedValue,
  ): Promise<WirePutResult> {
    if (!result.ok) return toWirePutResult(result);
    const needsValue = result.value !== null && result.value.isBlobRef();
    const needsPrev = result.previous !== null && result.previous.isBlobRef();
    if (!needsValue && !needsPrev) return toWirePutResult(result);
    const value =
      needsValue && result.value !== null
        ? result.swapped && knownInlineValue !== undefined
          ? knownInlineValue
          : await this.hydrateValue(result.value)
        : result.value;
    const previous =
      needsPrev && result.previous !== null
        ? await this.hydrateValue(result.previous)
        : result.previous;
    return toWirePutResult({ ...result, value, previous });
  }

  private async hydrateWireRm(result: ShardRmResult): Promise<WireRmResult> {
    if (result.ok && result.previous !== null && result.previous.isBlobRef()) {
      const previous = await this.hydrateValue(result.previous);
      return toWireRmResult({ ...result, previous });
    }
    return toWireRmResult(result);
  }

  private async hydrateWireScanPage(result: ShardScanPageResult): Promise<WireScanPageResult> {
    if (!result.ok || !result.entries.some((e) => e.value.isBlobRef())) {
      return toWireScanPageResult(result);
    }
    const entries = await Promise.all(
      result.entries.map(async (entry) =>
        entry.value.isBlobRef() ? { ...entry, value: await this.hydrateValue(entry.value) } : entry,
      ),
    );
    return toWireScanPageResult({ ...result, entries });
  }

  private async hydrateWireTx(result: ShardTxResult): Promise<WireTxResult> {
    if (
      result.ok &&
      !result.committed &&
      result.conflict.value !== null &&
      result.conflict.value.isBlobRef()
    ) {
      const value = await this.hydrateValue(result.conflict.value);
      return toWireTxResult({
        ...result,
        conflict: { ...result.conflict, value },
      });
    }
    return toWireTxResult(result);
  }

  private async hydrateWireOutbox(
    entries: readonly OutboxEntry[],
  ): Promise<readonly WireOutboxEntry[]> {
    if (!entries.some((e) => e.value !== null && e.value.isBlobRef())) {
      return entries.map(toWireOutboxEntry);
    }
    const hydrated = await Promise.all(
      entries.map(async (entry) =>
        entry.value !== null && entry.value.isBlobRef()
          ? { ...entry, value: await this.hydrateValue(entry.value) }
          : entry,
      ),
    );
    return hydrated.map(toWireOutboxEntry);
  }

  private async ensureBlobGcScheduled(deadlineMs: number): Promise<void> {
    if (this.env.KEYSTONE_BLOBS === undefined) return;
    const nowMs = Date.now();
    if (this.scheduledBlobGcAtMs !== null && this.scheduledBlobGcAtMs <= nowMs) {
      this.scheduledBlobGcAtMs = null;
    }
    if (this.scheduledBlobGcAtMs !== null && this.scheduledBlobGcAtMs <= deadlineMs) {
      return;
    }
    const target = Math.max(nowMs, deadlineMs);
    try {
      await this.alarms.gcBlobs(target);
      this.scheduledBlobGcAtMs = target;
    } catch {
      this.scheduledBlobGcAtMs = null;
    }
  }

  private async scheduleBlobGcIfNeeded(): Promise<void> {
    if (this.env.KEYSTONE_BLOBS === undefined) return;
    const next = this.core.nextBlobGcDeadlineMs(true);
    if (next !== null) {
      await this.ensureBlobGcScheduled(next);
    }
  }

  async gcBlobs(nowMs?: number): Promise<{
    readonly deletedCount: number;
    readonly remainingCount: number;
    readonly blockedByOutbox: boolean;
  }> {
    return await this.runBlobGc(nowMs);
  }

  private async runBlobGc(nowMs?: number): Promise<{
    readonly deletedCount: number;
    readonly remainingCount: number;
    readonly blockedByOutbox: boolean;
  }> {
    const bucket = this.env.KEYSTONE_BLOBS;
    this.scheduledBlobGcAtMs = null;
    if (bucket === undefined) {
      return {
        deletedCount: 0,
        remainingCount: this.core.pendingBlobGcCount(),
        blockedByOutbox: false,
      };
    }
    const effectiveNow = nowMs ?? Date.now();
    // Respect outbox pin: never delete retired blobs while outbox rows remain undrained
    // (proved in spec/keystone-blobs.spock: no_dangling_outbox).
    const blockedByOutbox = this.core.outboxCount() > 0;
    const due = this.core.readDueBlobGc(effectiveNow, 64, !blockedByOutbox);
    if (due.length > 0) {
      const keys = due.map((entry) => entry.r2Key);
      await bucket.delete(keys);
      this.core.ackBlobGc(keys);
    }
    const remainingCount = this.core.pendingBlobGcCount();
    if (remainingCount > 0) {
      if (blockedByOutbox) {
        const nextPending = this.core.nextBlobGcDeadlineMs(false);
        const retryAt =
          nextPending !== null
            ? Math.min(nextPending, effectiveNow + Math.max(1_000, this.blobRetireGraceMs))
            : effectiveNow + Math.max(1_000, this.blobRetireGraceMs);
        await this.ensureBlobGcScheduled(retryAt);
      } else {
        const next = this.core.nextBlobGcDeadlineMs(true);
        if (next !== null) {
          await this.ensureBlobGcScheduled(Math.max(effectiveNow + 100, next));
        }
      }
    }
    return {
      deletedCount: due.length,
      remainingCount,
      blockedByOutbox,
    };
  }
}
