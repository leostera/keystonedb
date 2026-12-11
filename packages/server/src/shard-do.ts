// Cloudflare Durable Object wrapping KeystoneShardCore (1 DO per file).
// Uses Durability for alarm-backed splits, at-least-once router notices, and load telemetry.

import {
  Cursor,
  DEFAULT_SHARD_CONFIG,
  KEYSTONE_TRACE,
  EncodedValue,
  fromWireSplitCopyPayload,
  Jurisdiction,
  LamportVersion,
  OrderedTerm,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  toWireCountRangeResult,
  toWireGetResult,
  toWireOutboxEntry,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  toWireShardMeta,
  toWireShardStatsReport,
  toWireSplitCopyPayload,
  toWireSplitNotice,
  type KeystoneShardConfig,
  type KeystoneSqlStorage,
  type OverloadReason,
  type ScanDirection,
  type ShardStatsReport,
  type ShardStatus,
  type SplitCopyPayload,
  type SplitTrigger,
  type WatchLogEntry,
  type WatchServerFrame,
  type WireCountRangeResult,
  type WireGetResult,
  type WireOutboxEntry,
  type WireOverloadedResult,
  type WirePutResult,
  type WireRmResult,
  type WireScanPageResult,
  type WireShardMeta,
  type WireShardStatsReport,
  type WireSplitCopyPayload,
  type WireSplitNotice,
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
import { KeystoneRouterCore } from "./router-core.js";
import { KeystoneShardCore } from "./shard-core.js";
import { ShardLoadTracker } from "./shard-load.js";

export interface KeystoneRouterRpcStub {
  applyNotice(
    notice: WireSplitNotice,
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
}

interface WatchSocketAttachment {
  readonly prefixHex: string;
  readonly endHex: string | null;
  readonly lastVersion: number;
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

const DEFAULT_ROOT_NAME = "keystone:root";
const OVERLOAD_RETRY_BASE_MS = 500;
const OVERLOAD_RETRY_JITTER_MS = 500;
const MIN_SPLIT_ROWS = 2;
const STATS_REPORT_INTERVAL_MS = 5_000;
const STATS_REPORT_DELTA_OPS = 32;
const OUTBOX_DRAINER_NOTIFY_INTERVAL_MS = 1_000;
const ROOT_NAME_PREFIX = `${DEFAULT_ROOT_NAME}:`;
const WATCH_SOCKET_TAG = "keystone:watch";

function isWatchSocketAttachment(value: unknown): value is WatchSocketAttachment {
  if (typeof value !== "object" || value === null) return false;
  if (!("prefixHex" in value) || typeof value.prefixHex !== "string") return false;
  if (!("endHex" in value) || (value.endHex !== null && typeof value.endHex !== "string")) {
    return false;
  }
  if (!("lastVersion" in value) || typeof value.lastVersion !== "number") return false;
  return true;
}

function keyMatchesPrefix(key: OrderedTerm, prefixHex: string, endHex: string | null): boolean {
  const start = prefixHex.length > 0 ? OrderedTerm.fromHex(prefixHex) : OrderedTerm.EMPTY;
  if (key.lt(start)) return false;
  if (endHex === null) return true;
  const end = Cursor.fromHex(endHex);
  return key.lt(end);
}

function prefixOverlapsRightHalf(splitKey: OrderedTerm, endHex: string | null): boolean {
  if (endHex === null) return true;
  const end = Cursor.fromHex(endHex);
  return splitKey.lt(end);
}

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
  }>;
  private readonly alarms: DurabilityAlarms<"reapTtl">;
  private scheduledTtlDeadlineMs: number | null = null;
  private lastRpsSplitAt = Number.NEGATIVE_INFINITY;
  private lastStatsReportAt = 0;
  private lastDrainerNotifyAt = Number.NEGATIVE_INFINITY;
  private dirtyOpsSinceReport = 0;
  private activeSplit: Promise<{
    readonly notice: WireSplitNotice | null;
    readonly copyFailed: boolean;
  }> | null = null;

  constructor(ctx: DurableObjectState, env: KeystoneShardEnv) {
    super(ctx, env);
    KeystoneShardCore.migrate(this.ctx.storage);
    this.config = resolveShardConfig(env);
    this.load = new ShardLoadTracker(this.config.rpsWindowSeconds);
    const sql: KeystoneSqlStorage = this.ctx.storage.sql;
    this.core = new KeystoneShardCore(ShardId.fromDoId(this.ctx.id), sql, this.ctx.storage);
    this.scheduler = new DurabilityScheduler({ context: this.ctx });
    this.jobs = new Durability({
      scheduler: this.scheduler,
      retries: { maxAttempts: 5 },
      handlers: {
        split: async ({ payload }: DurableCall<SplitJobPayload>) => {
          // Ignore cloned Durability jobs after a verbatim SQLite snapshot restore on R.
          if (payload.sourceShardId !== this.ctx.id.toString()) {
            return false;
          }
          const table = this.resolveTableName(payload.table);
          const outcome = await this.executeSplit(undefined, payload.trigger, table);
          if (outcome.copyFailed) {
            throw new Error(
              `KEYSTONE shard ${this.ctx.id.toString()} failed to copy split payload`,
            );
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
          return router.applyNotice(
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
        },
      },
    });
    this.alarms = new DurabilityAlarms({
      scheduler: this.scheduler,
      handlers: {
        reapTtl: async () => {
          await this.runTtlReap();
        },
      },
    });
    // Handle keep-alive pings in the runtime without waking a hibernated shard DO.
    if (typeof this.ctx.setWebSocketAutoResponse === "function") {
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    }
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

  private ensureRootIfUnused(table?: string, jurisdiction?: string | null): TableName {
    const resolved = this.resolveTableName(table);
    const resolvedJurisdiction = this.resolveJurisdiction(jurisdiction);
    if (this.core.meta().status === "unused" && this.isRootShard(resolved, resolvedJurisdiction)) {
      this.core.initRoot(resolved, resolvedJurisdiction);
    }
    return resolved;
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
    if (this.core.rowCount() < MIN_SPLIT_ROWS) {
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
    if ((overBytes || overRows) && this.core.rowCount() >= MIN_SPLIT_ROWS) {
      await this.scheduleSplit(table, "size");
    }
  }

  initRoot(table: string, jurisdiction?: string | null): void {
    this.core.initRoot(TableName.parse(table), Jurisdiction.parseNullable(jurisdiction));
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

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);

      const parsedExpected =
        expected === undefined
          ? undefined
          : expected === null
            ? null
            : EncodedValue.parse(expected);
      const encodedValue = EncodedValue.parse(value);
      const normalizedExpiresAt =
        expiresAtMs !== undefined && expiresAtMs !== null ? expiresAtMs : null;
      const result = this.core.put(term, encodedValue, parsedExpected, {
        maxBytes: this.config.maxBytes,
        currentBytes: this.effectiveBytes(),
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        nowMs,
        expiresAtMs: normalizedExpiresAt,
        retryAfterMs: retryAfterDelayMs(),
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
      });

      if (!result.ok && result.code === "OVERLOADED") {
        if (result.reason === "OUTBOX_BACKPRESSURE") {
          this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        } else {
          await this.maybeScheduleSizeSplit(resolvedTable);
        }
        return toWirePutResult(result);
      }
      if (result.ok && result.swapped) {
        this.broadcastWatchEvent({
          version: result.version ?? this.core.versionClock(),
          key: term,
          op: "put",
          value: encodedValue,
          expiresAtMs: normalizedExpiresAt,
        });
        if (normalizedExpiresAt !== null) {
          await this.ensureTtlReapScheduled(normalizedExpiresAt);
        }
        if (result.version !== undefined) {
          this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        await this.maybeScheduleSizeSplit(resolvedTable);
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return toWirePutResult(result);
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

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);
      const parsedExpected = expected !== undefined ? EncodedValue.parse(expected) : undefined;
      const result = this.core.rm(term, parsedExpected, {
        maxOutboxRows: this.config.maxOutboxRows,
        watchLogMaxRows: this.config.watchLogMaxRows,
        nowMs,
        retryAfterMs: retryAfterDelayMs(),
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
      });
      if (!result.ok && result.code === "OVERLOADED" && result.reason === "OUTBOX_BACKPRESSURE") {
        this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, true);
        return toWireRmResult(result);
      }
      if (result.ok && result.deleted) {
        this.broadcastWatchEvent({
          version: result.version ?? this.core.versionClock(),
          key: term,
          op: "rm",
          value: null,
          expiresAtMs: null,
        });
        if (result.version !== undefined) {
          this.maybeNotifyOutboxDrainer(nowMs, resolvedTable, false);
        }
        this.maybeScheduleStatsReport(nowMs, resolvedTable);
      }
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return toWireRmResult(result);
    } finally {
      finish();
    }
  }

  enableOutbox(table?: string, jurisdiction?: string | null): void {
    this.ensureRootIfUnused(table, jurisdiction);
    this.core.enableOutbox();
  }

  readOutbox(
    limit?: number,
    table?: string,
    jurisdiction?: string | null,
  ): readonly WireOutboxEntry[] {
    this.ensureRootIfUnused(table, jurisdiction);
    return this.core.readOutbox(limit).map(toWireOutboxEntry);
  }

  ackOutbox(seqs: readonly number[], table?: string, jurisdiction?: string | null): number {
    this.ensureRootIfUnused(table, jurisdiction);
    return this.core.ackOutbox(seqs.map((s) => OutboxSeq.parse(s)));
  }

  private maybeNotifyOutboxDrainer(nowMs: number, table: TableName, urgent: boolean): void {
    const drainerNs = this.env.KEYSTONE_OUTBOX_DRAINER;
    if (drainerNs === undefined) return;
    if (!urgent && nowMs - this.lastDrainerNotifyAt < OUTBOX_DRAINER_NOTIFY_INTERVAL_MS) {
      return;
    }
    this.lastDrainerNotifyAt = nowMs;
    const jurisdiction = this.core.jurisdiction();
    const scopedNs = jurisdiction !== null ? drainerNs.jurisdiction(jurisdiction) : drainerNs;
    this.ctx.waitUntil(
      scopedNs
        .getByName(`dots:drainer:${table}`)
        .notifyPending(table, jurisdiction)
        .catch(() => {
          // Best-effort wake; drainer retries durably once notified.
        }),
    );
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

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);
      const result = this.core.get(term);
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return toWireGetResult(result);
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

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);
      const result = this.core.scanPage(
        parsedCursor,
        parsedEndBound,
        limit,
        direction,
        traceScanId,
      );
      await this.maybeScheduleRpsSplit(nowMs, resolvedTable);
      return toWireScanPageResult(result);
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

      const resolvedTable = this.ensureRootIfUnused(table, jurisdiction);
      const result = this.core.countRange(
        parsedCursor,
        endBound !== null ? Cursor.fromBytes(endBound) : null,
        traceCountId,
      );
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
  ): Promise<{
    readonly applied: boolean;
    readonly matches: boolean;
    readonly versionClock: number;
  }> {
    const outcome = this.core.applySplitCopy(fromWireSplitCopyPayload(payload), table);
    if (outcome.applied) {
      await this.syncTtlReapAlarm();
    }
    return outcome;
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

  // Step 2c (native snapshot settle): R drops keys < mid, purges cloned Durability rows,
  // deletes cloned physical alarm, marks itself active, and arms R's TTL alarm if needed.
  async settleSnapshot(
    table: string,
    expectedLo?: Uint8Array,
  ): Promise<{ readonly settled: boolean; readonly versionClock: number }> {
    const result = this.core.settleFromSnapshot(
      expectedLo !== undefined ? OrderedTerm.parse(expectedLo) : undefined,
      table,
    );
    if (result.settled) {
      await this.ctx.storage.deleteAlarm();
      this.scheduledTtlDeadlineMs = null;
      await this.syncTtlReapAlarm();
    }
    return result;
  }

  private async ensureTtlReapScheduled(deadlineMs: number): Promise<void> {
    if (this.scheduledTtlDeadlineMs !== null && this.scheduledTtlDeadlineMs <= deadlineMs) {
      return;
    }
    const target = Math.max(Date.now(), deadlineMs);
    this.scheduledTtlDeadlineMs = deadlineMs;
    await this.alarms.reapTtl(target);
  }

  private async syncTtlReapAlarm(): Promise<void> {
    const nextDeadline = this.core.nextTtlDeadlineMs();
    if (nextDeadline === null) {
      this.scheduledTtlDeadlineMs = null;
      return;
    }
    this.scheduledTtlDeadlineMs = nextDeadline;
    await this.alarms.reapTtl(Math.max(Date.now(), nextDeadline));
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
    this.scheduledTtlDeadlineMs = null;
    const outcome = this.core.reapExpired(effectiveNow, this.config.ttlReapBatchSize, {
      watchLogMaxRows: this.config.watchLogMaxRows,
    });
    for (const entry of outcome.reaped) {
      this.broadcastWatchEvent(entry);
    }
    if (outcome.reaped.length > 0) {
      const table = this.core.tableName();
      if (this.core.outboxEnabled()) {
        this.maybeNotifyOutboxDrainer(effectiveNow, table, false);
      }
      this.maybeScheduleStatsReport(effectiveNow, table);
    }
    if (outcome.hasMore) {
      this.scheduledTtlDeadlineMs = effectiveNow;
      await this.alarms.reapTtl(effectiveNow);
    } else if (outcome.nextDeadlineMs !== null) {
      this.scheduledTtlDeadlineMs = outcome.nextDeadlineMs;
      await this.alarms.reapTtl(Math.max(effectiveNow, outcome.nextDeadlineMs));
    }
    return {
      reapedCount: outcome.reaped.length,
      nextDeadlineMs: outcome.nextDeadlineMs,
      hasMore: outcome.hasMore,
    };
  }

  private sendWatchFrame(ws: WebSocket, frame: WatchServerFrame): boolean {
    try {
      ws.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  }

  private broadcastWatchEvent(entry: WatchLogEntry): void {
    const sockets = this.ctx.getWebSockets(WATCH_SOCKET_TAG);
    if (sockets.length === 0) return;
    const shardId = this.ctx.id.toString();
    const keyHex = entry.key.toHex();
    const decodedValue = entry.value !== null ? entry.value.decode() : null;
    const frame: WatchServerFrame = {
      type: "event",
      shardId,
      keyHex,
      op: entry.op,
      version: entry.version,
      value: decodedValue,
      ...(entry.expiresAtMs !== null ? { expiresAtMs: entry.expiresAtMs } : {}),
    };
    const serialized = JSON.stringify(frame);
    for (const ws of sockets) {
      const att = ws.deserializeAttachment();
      if (!isWatchSocketAttachment(att)) continue;
      if (entry.version <= att.lastVersion) continue;
      if (!keyMatchesPrefix(entry.key, att.prefixHex, att.endHex)) continue;
      try {
        ws.send(serialized);
        ws.serializeAttachment({
          prefixHex: att.prefixHex,
          endHex: att.endHex,
          lastVersion: entry.version,
        });
      } catch {
        // Closed socket will be cleaned up by platform WebSocket close handler.
      }
    }
  }

  private broadcastWatchSplit(
    splitKey: OrderedTerm,
    rightShardId: ShardId,
    resumeVersion: LamportVersion,
  ): void {
    const sockets = this.ctx.getWebSockets(WATCH_SOCKET_TAG);
    if (sockets.length === 0) return;
    const frame: WatchServerFrame = {
      type: "split",
      shardId: this.ctx.id.toString(),
      splitKeyHex: splitKey.toHex(),
      rightShardId,
      resumeVersion,
    };
    const serialized = JSON.stringify(frame);
    for (const ws of sockets) {
      const att = ws.deserializeAttachment();
      if (!isWatchSocketAttachment(att)) continue;
      if (!prefixOverlapsRightHalf(splitKey, att.endHex)) continue;
      try {
        ws.send(serialized);
      } catch {
        // Closed socket ignored.
      }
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
    const prefixHex = url.searchParams.get("prefixHex") ?? "";
    const endHexParam = url.searchParams.get("endHex");
    const endHex = endHexParam !== null && endHexParam.length > 0 ? endHexParam : null;
    const afterVersionParam = url.searchParams.get("afterVersion");

    this.ensureRootIfUnused(table, jurisdiction);
    if (this.core.isUnsettledSnapshot() || this.core.meta().status === "unused") {
      return new Response("Shard not ready", { status: 503 });
    }
    const prefixStart = prefixHex.length > 0 ? OrderedTerm.fromHex(prefixHex) : OrderedTerm.EMPTY;
    const prefixEnd = endHex !== null ? Cursor.fromHex(endHex) : null;

    const pair = new WebSocketPair();
    const clientSocket = pair[0];
    const serverSocket = pair[1];
    this.ctx.acceptWebSocket(serverSocket, [WATCH_SOCKET_TAG]);

    const shardId = this.ctx.id.toString();
    const meta = this.core.meta();
    const moved = this.core.movedFor(prefixStart);
    if (moved !== null) {
      this.sendWatchFrame(serverSocket, {
        type: "moved",
        shardId,
        splitKeyHex: moved.splitKey.toHex(),
        rightShardId: moved.rightShardId,
      });
      serverSocket.close(1000, "MOVED");
      return new Response(null, { status: 101, webSocket: clientSocket });
    }

    let lastVersion = this.core.versionClock();
    if (afterVersionParam !== null && afterVersionParam.length > 0) {
      const parsedAfter = Number.parseInt(afterVersionParam, 10);
      if (Number.isSafeInteger(parsedAfter) && parsedAfter >= 0) {
        const replay = this.core.readWatchLogSince(
          LamportVersion.parse(parsedAfter),
          prefixStart,
          prefixEnd,
          this.config.watchLogMaxRows,
        );
        if (replay.compacted) {
          serverSocket.serializeAttachment({
            prefixHex,
            endHex,
            lastVersion: replay.currentVersion,
          });
          this.sendWatchFrame(serverSocket, {
            type: "resync_required",
            shardId,
            currentVersion: replay.currentVersion,
            reason: "compacted",
          });
          return new Response(null, { status: 101, webSocket: clientSocket });
        }
        this.sendWatchFrame(serverSocket, {
          type: "ready",
          shardId,
          loHex: meta.lo.toHex(),
          hiHex: meta.hi !== null ? meta.hi.toHex() : null,
          rightShardId: meta.rightShardId,
          currentVersion: replay.currentVersion,
        });
        // Clamp lastVersion to replay.currentVersion so a stale/ahead afterVersion can
        // never cause this shard to drop future live events.
        lastVersion = LamportVersion.parse(Math.min(parsedAfter, replay.currentVersion));
        for (const ev of replay.events) {
          this.sendWatchFrame(serverSocket, {
            type: "event",
            shardId,
            keyHex: ev.key.toHex(),
            op: ev.op,
            version: ev.version,
            value: ev.value !== null ? ev.value.decode() : null,
            ...(ev.expiresAtMs !== null ? { expiresAtMs: ev.expiresAtMs } : {}),
          });
          if (ev.version > lastVersion) {
            lastVersion = ev.version;
          }
        }
        serverSocket.serializeAttachment({
          prefixHex,
          endHex,
          lastVersion,
        });
        return new Response(null, { status: 101, webSocket: clientSocket });
      }
    }

    serverSocket.serializeAttachment({
      prefixHex,
      endHex,
      lastVersion,
    });
    this.sendWatchFrame(serverSocket, {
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
    if (typeof message === "string" && message === "ping") {
      try {
        ws.send("pong");
      } catch {
        // Ignore closed socket.
      }
    }
  }

  override webSocketClose(ws: WebSocket, code: number, reason: string): void {
    try {
      ws.close(code, reason);
    } catch {
      // Already closed.
    }
  }

  override webSocketError(ws: WebSocket): void {
    try {
      ws.close(1011, "error");
    } catch {
      // Already closed.
    }
  }

  override async alarm(info?: AlarmInvocationInfo): Promise<void> {
    if (this.core.isUnsettledSnapshot()) {
      return;
    }
    await this.scheduler.alarm(info);
  }

  async splitNow(explicitMid?: Uint8Array, table?: string): Promise<WireSplitNotice | null> {
    const outcome = await this.executeSplit(explicitMid, "manual", table);
    return outcome.notice;
  }

  private async executeSplit(
    explicitMid: Uint8Array | undefined,
    trigger: SplitTrigger,
    table?: string,
  ): Promise<{ readonly notice: WireSplitNotice | null; readonly copyFailed: boolean }> {
    if (this.activeSplit !== null) {
      return this.activeSplit;
    }
    const run = this.runSplitOnce(explicitMid, trigger, table);
    this.activeSplit = run;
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
      // Crash recovery: rebuild payload from frozen [mid, hi) and finish the split.
      const splitMid = current.split.mid;
      rightShardId = current.split.rightShardId;
      const rightEntries = this.core.rawEntriesFrom(splitMid);
      const rightOutbox = this.core
        .readOutbox(Number.MAX_SAFE_INTEGER)
        .filter((ev) => ev.key.gte(splitMid));
      payload = {
        lo: splitMid,
        hi: current.hi,
        rightShardId: current.rightShardId,
        entries: rightEntries,
        jurisdiction,
        versionClock: this.core.versionClock(),
        outboxEnabled: this.core.outboxEnabled(),
        outbox: rightOutbox,
      };
    } else if (current.status === "active") {
      rightShardId = ShardId.fromDoId(shardNs.newUniqueId());
      const chosenMid =
        explicitMid !== undefined
          ? OrderedTerm.parse(explicitMid)
          : trigger === "rps"
            ? (this.load.pickHotKeySplitPoint(current.lo, current.hi) ?? undefined)
            : undefined;
      payload = this.core.beginSplit(rightShardId, chosenMid);
      if (payload === null) return { notice: null, copyFailed: false };
    } else {
      return { notice: null, copyFailed: false };
    }

    const rightId = shardNs.idFromString(rightShardId);
    const copied = await this.copyToRightShard(shardNs, rightId, payload, resolvedTable);
    if (!copied.ok) {
      this.core.abortSplit(rightShardId);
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
      this.broadcastWatchSplit(notice.splitKey, notice.rightShardId, resumeVersion);
      await this.syncTtlReapAlarm();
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
      await this.enqueueRouterNotice(
        notice.splitKey,
        notice.rightShardId,
        resolvedTable,
        jurisdiction,
        leftStats,
        rightStats,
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
    rightStats: ShardStatsReport,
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
          rightStats: serializeStatsReport(rightStats),
        },
      });
    } catch (err) {
      if (err instanceof DuplicateDurableCallError) return;
      // Router notifications are best-effort; MOVED responses heal stale caches.
    }
  }

  private async copyToRightShard(
    shardNs: DurableObjectNamespace<KeystoneShardDO>,
    rightId: DurableObjectId,
    payload: SplitCopyPayload,
    table: string,
  ): Promise<{ readonly ok: boolean; readonly rightInitVersion: LamportVersion | null }> {
    const storage = asSnapshotStorage(this.ctx.storage);
    if (storage.snapshot !== undefined) {
      try {
        const snapshot = await storage.snapshot();
        const restoreStub = shardNs.get(rightId);
        try {
          await restoreStub.restoreFromSnapshot(snapshot, table);
        } catch {
          // ctx.abort() closes the restore RPC so R wakes on the restored snapshot.
        }
        const settleStub = shardNs.get(rightId);
        const settled = await settleStub.settleSnapshot(table, payload.lo.toBytes());
        if (settled.settled) {
          return { ok: true, rightInitVersion: LamportVersion.parse(settled.versionClock) };
        }
      } catch {
        // Local workerd does not implement snapshots yet; fall back to logical copy.
      }
    }

    try {
      const stub = shardNs.get(rightId);
      const outcome = await stub.applySplitCopy(toWireSplitCopyPayload(payload), table);
      if (outcome.applied || outcome.matches) {
        return {
          ok: true,
          rightInitVersion: LamportVersion.parse(outcome.versionClock),
        };
      }
      return { ok: false, rightInitVersion: null };
    } catch {
      return { ok: false, rightInitVersion: null };
    }
  }
}
