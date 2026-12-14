// Pure SQLite state machine for the KEYSTONE grow-only CRDT Router DO.
// Directly implements the protocol proved in spec/keystone-router.spock.

import {
  Cursor,
  KEYSTONE_TRACE,
  OrderedTerm,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type MergeCandidate,
  type MergeNotice,
  type RouteEntry,
  type RouterShardSummary,
  type RouterTableStats,
  type ShardStatsReport,
  type ShardStatus,
  type SplitNotice,
} from "@keystonedb/shared";
import {
  createKeystoneMigrationStorage,
  KEYSTONE_ROUTER_MIGRATIONS_TABLE,
  keystoneRouterMigrations,
  migrateKeystoneSchema,
  type KeystoneMigrationStorage,
  type DurabilityMigrationResult,
} from "./migrations.js";

const ROUTER_NAME_PREFIX = "keystone:router:";

function toBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return new Uint8Array(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value.slice(0));
  throw new TypeError("Expected BLOB column from SQLite");
}

function toTerm(value: unknown): OrderedTerm {
  return OrderedTerm.parse(toBytes(value));
}

function toStr(value: unknown): string {
  if (typeof value === "string") return value;
  throw new TypeError("Expected TEXT column from SQLite");
}

interface CachedShardStats {
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: StatsEpoch;
  readonly seq: StatsSeq;
  readonly updatedAtMs: number;
}

function isNewerReport(
  incomingEpoch: StatsEpoch,
  incomingSeq: StatsSeq,
  incomingUpdatedAtMs: number,
  storedEpoch: StatsEpoch,
  storedSeq: StatsSeq,
  storedUpdatedAtMs: number,
): boolean {
  if (incomingEpoch !== storedEpoch) return incomingEpoch > storedEpoch;
  // Compare (updatedAtMs, seq) within an epoch so a shard that hibernates and wakes cold
  // with RAM stats_seq reset to 1 still supersedes older reports without persisting stats_seq.
  if (incomingUpdatedAtMs !== storedUpdatedAtMs) {
    return incomingUpdatedAtMs > storedUpdatedAtMs;
  }
  return incomingSeq > storedSeq;
}

export class KeystoneRouterCore {
  static nameFor(table: TableName | string): string {
    return `${ROUTER_NAME_PREFIX}${TableName.parse(table)}`;
  }

  static migrate(
    storage: KeystoneMigrationStorage,
    target?: string | null,
  ): DurabilityMigrationResult {
    return migrateKeystoneSchema(storage, keystoneRouterMigrations, {
      table: KEYSTONE_ROUTER_MIGRATIONS_TABLE,
      ...(target !== undefined ? { target } : {}),
    });
  }

  private readonly rootShardId: ShardId;
  private readonly sql: KeystoneSqlStorage;
  private readonly tx: KeystoneTransactionHost;
  // Ephemeral shard telemetry lives in DO RAM so frequent stats reports never trigger
  // SQLite WAL commits / 5-follower SRS replication on the global router DO.
  private readonly shardStats = new Map<ShardId, CachedShardStats>();
  // RAM cache of shard IDs already confirmed present in keystone_routes (0 SQLite ops on steady state).
  private readonly knownRouteShardIds = new Set<ShardId>();

  constructor(rootShardId: ShardId, sql: KeystoneSqlStorage, tx: KeystoneTransactionHost) {
    this.rootShardId = rootShardId;
    this.sql = sql;
    this.tx = tx;
    this.initSchema(rootShardId);
    this.knownRouteShardIds.add(rootShardId);
  }

  private initSchema(rootShardId: ShardId): void {
    KeystoneRouterCore.migrate(createKeystoneMigrationStorage(this.sql, this.tx));
    // Read-only fast path: skip INSERT OR IGNORE on warm/cold wakes when root route exists.
    const emptyBytes = OrderedTerm.EMPTY.toBytes();
    const hasRoot =
      this.sql
        .exec("SELECT 1 FROM keystone_routes WHERE split_key = ? LIMIT 1", emptyBytes)
        .toArray().length > 0;
    if (!hasRoot) {
      this.sql.exec(
        "INSERT OR IGNORE INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
        emptyBytes,
        rootShardId,
      );
    }
  }

  private upsertStatsInMemory(report: ShardStatsReport): boolean {
    const existing = this.shardStats.get(report.shardId);
    if (
      existing !== undefined &&
      !isNewerReport(
        report.epoch,
        report.seq,
        report.updatedAtMs,
        existing.epoch,
        existing.seq,
        existing.updatedAtMs,
      )
    ) {
      return false;
    }
    this.shardStats.set(report.shardId, {
      status: report.status,
      rowCount: report.rowCount,
      liveBytes: report.liveBytes,
      rps: report.rps,
      epoch: report.epoch,
      seq: report.seq,
      updatedAtMs: report.updatedAtMs,
    });
    return true;
  }

  // Monotonic telemetry update from a leaf shard (RAM-only on steady state: 0 SQLite / SRS writes).
  // If a child shard reports stats before/without its SplitNotice arriving, self-heal its grow-only
  // route entry so Router snapshots and outbox drainers never permanently miss a split sibling.
  reportStats(report: ShardStatsReport): boolean {
    if (!report.lo.isEmpty() && !this.knownRouteShardIds.has(report.shardId)) {
      const splitKeyBytes = report.lo.toBytes();
      const existing = this.sql
        .exec("SELECT shard_id FROM keystone_routes WHERE split_key = ?", splitKeyBytes)
        .toArray();
      if (existing[0] === undefined) {
        this.tx.transactionSync(() => {
          this.sql.exec(
            "INSERT OR IGNORE INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
            splitKeyBytes,
            report.shardId,
          );
        });
      }
      this.knownRouteShardIds.add(report.shardId);
    }
    const applied = this.upsertStatsInMemory(report);
    KEYSTONE_TRACE.emit("keystone-router", "router_apply_stats", {
      shardId: report.shardId,
      epoch: report.epoch,
      seq: report.seq,
      applied,
    });
    return applied;
  }

  // Commutative, idempotent grow-only insert of `mid -> rightShardId` plus optional split stats.
  applyNotice(notice: SplitNotice): boolean {
    const splitKeyBytes = notice.splitKey.toBytes();
    const inserted = this.tx.transactionSync(() => {
      const existing = this.sql
        .exec("SELECT split_key, shard_id FROM keystone_routes WHERE split_key = ?", splitKeyBytes)
        .toArray();
      if (existing[0] === undefined) {
        this.sql.exec(
          "INSERT INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
          splitKeyBytes,
          notice.rightShardId,
        );
        return true;
      }
      return false;
    });
    this.knownRouteShardIds.add(notice.rightShardId);
    if (notice.leftStats !== undefined) {
      this.upsertStatsInMemory(notice.leftStats);
    }
    if (notice.rightStats !== undefined) {
      this.upsertStatsInMemory(notice.rightStats);
    }

    KEYSTONE_TRACE.emit("keystone-router", "router_apply", {
      splitKey: splitKeyBytes,
      rightShardId: notice.rightShardId,
      inserted,
    });
    return inserted;
  }

  // Return the route entry with the largest split_key <= target.
  lookup(target: OrderedTerm | Cursor): RouteEntry {
    const row = this.sql
      .exec(
        "SELECT split_key, shard_id FROM keystone_routes WHERE split_key <= ? ORDER BY split_key DESC LIMIT 1",
        target.toBytes(),
      )
      .one();
    return {
      splitKey: toTerm(row["split_key"]),
      shardId: ShardId.parse(toStr(row["shard_id"])),
    };
  }

  // Return all route entries in ascending split_key order for isolate cache warming.
  snapshot(): readonly RouteEntry[] {
    const rows = this.sql
      .exec("SELECT split_key, shard_id FROM keystone_routes ORDER BY split_key ASC")
      .toArray();
    return rows.map((row) => ({
      splitKey: toTerm(row["split_key"]),
      shardId: ShardId.parse(toStr(row["shard_id"])),
    }));
  }

  // Reset router routes & telemetry back to single root shard (used by dropTable()).
  resetTable(): void {
    const emptyBytes = OrderedTerm.EMPTY.toBytes();
    this.tx.transactionSync(() => {
      this.sql.exec("DELETE FROM keystone_routes WHERE split_key != ?", emptyBytes);
      this.sql.exec(
        "INSERT OR IGNORE INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
        emptyBytes,
        this.rootShardId,
      );
    });
    this.shardStats.clear();
    this.knownRouteShardIds.clear();
    this.knownRouteShardIds.add(this.rootShardId);
  }

  // Apply a zero-copy merge notice: remove the retired right shard from keystone_routes
  // and RAM telemetry, and update left shard stats when attached.
  applyMergeNotice(notice: MergeNotice): boolean {
    if (notice.mergedKey.isEmpty() || notice.retiredShardId === this.rootShardId) {
      return false;
    }
    const removed = this.tx.transactionSync(() => {
      const existing = this.sql
        .exec(
          "SELECT shard_id FROM keystone_routes WHERE split_key = ?",
          notice.mergedKey.toBytes(),
        )
        .toArray();
      if (existing.length === 0 || String(existing[0]!["shard_id"]) !== notice.retiredShardId) {
        return false;
      }
      this.sql.exec(
        "DELETE FROM keystone_routes WHERE split_key = ? AND shard_id = ?",
        notice.mergedKey.toBytes(),
        notice.retiredShardId,
      );
      return true;
    });
    this.shardStats.delete(notice.retiredShardId);
    this.knownRouteShardIds.delete(notice.retiredShardId);
    if (notice.leftStats !== undefined) {
      this.reportStats(notice.leftStats);
    }
    return removed;
  }

  // Zero-SQLite-write scan over RAM shard telemetry to find an empty non-root shard R
  // eligible for zero-copy reclamation back into its active left predecessor L.
  findMergeCandidate(nowMs: number, minCooldownMs = 60_000): MergeCandidate | null {
    const routes = this.snapshot();
    for (let i = 1; i < routes.length; i += 1) {
      const right = routes[i]!;
      const left = routes[i - 1]!;
      const rightStats = this.shardStats.get(right.shardId);
      if (rightStats === undefined) continue;
      if (rightStats.status !== "active" || rightStats.rowCount > 0) continue;
      if (nowMs - rightStats.updatedAtMs < minCooldownMs) continue;
      const leftStats = this.shardStats.get(left.shardId);
      if (leftStats !== undefined && leftStats.status !== "active") continue;
      return {
        leftShardId: left.shardId,
        rightShardId: right.shardId,
        mergedKey: right.splitKey,
      };
    }
    return null;
  }

  // 1-RPC table stats snapshot combining authoritative route ranges with RAM telemetry.
  stats(): RouterTableStats {
    const routes = this.snapshot();
    const byShardId = this.shardStats;

    let totalRows = 0;
    let totalLiveBytes = 0;
    let totalRps = 0;
    const shards: RouterShardSummary[] = routes.map((route, index) => {
      const nextRoute = routes[index + 1];
      const telemetry = byShardId.get(route.shardId);
      const rowCount = telemetry?.rowCount ?? 0;
      const liveBytes = telemetry?.liveBytes ?? 0;
      const rps = telemetry?.rps ?? 0;
      totalRows += rowCount;
      totalLiveBytes += liveBytes;
      totalRps += rps;
      return {
        shardId: route.shardId,
        splitKey: route.splitKey,
        hi: nextRoute !== undefined ? nextRoute.splitKey : null,
        rightShardId: nextRoute !== undefined ? nextRoute.shardId : null,
        status: telemetry?.status ?? "active",
        rowCount,
        liveBytes,
        rps,
        epoch: telemetry?.epoch ?? StatsEpoch.ZERO,
        seq: telemetry?.seq ?? StatsSeq.ZERO,
        updatedAtMs: telemetry?.updatedAtMs ?? 0,
      };
    });

    return {
      rootId: this.rootShardId,
      routeCount: routes.length,
      totalRows,
      totalLiveBytes,
      totalRps,
      shards,
    };
  }
}
