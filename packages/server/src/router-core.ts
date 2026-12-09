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

function toNum(value: unknown): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  throw new TypeError("Expected numeric column from SQLite");
}

function toStatus(value: unknown): ShardStatus {
  if (value === "unused" || value === "active" || value === "splitting") return value;
  return "active";
}

function isNewerReport(
  incomingEpoch: StatsEpoch,
  incomingSeq: StatsSeq,
  storedEpoch: StatsEpoch,
  storedSeq: StatsSeq,
): boolean {
  return incomingEpoch > storedEpoch || (incomingEpoch === storedEpoch && incomingSeq > storedSeq);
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

  constructor(rootShardId: ShardId, sql: KeystoneSqlStorage, tx: KeystoneTransactionHost) {
    this.rootShardId = rootShardId;
    this.sql = sql;
    this.tx = tx;
    this.initSchema(rootShardId);
  }

  private initSchema(rootShardId: ShardId): void {
    KeystoneRouterCore.migrate(createKeystoneMigrationStorage(this.sql, this.tx));
    this.sql.exec(
      "INSERT OR IGNORE INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
      OrderedTerm.EMPTY.toBytes(),
      rootShardId,
    );
  }

  private upsertStatsInTx(report: ShardStatsReport): boolean {
    const existing = this.sql
      .exec("SELECT epoch, seq FROM keystone_shard_stats WHERE shard_id = ?", report.shardId)
      .toArray();
    if (existing[0] !== undefined) {
      const storedEpoch = StatsEpoch.parse(toNum(existing[0]["epoch"]));
      const storedSeq = StatsSeq.parse(toNum(existing[0]["seq"]));
      if (!isNewerReport(report.epoch, report.seq, storedEpoch, storedSeq)) {
        return false;
      }
    }
    this.sql.exec(
      `INSERT OR REPLACE INTO keystone_shard_stats
       (shard_id, lo, hi, status, row_count, live_bytes, rps, epoch, seq, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      report.shardId,
      report.lo.toBytes(),
      report.hi !== null ? report.hi.toBytes() : null,
      report.status,
      report.rowCount,
      report.liveBytes,
      report.rps,
      report.epoch,
      report.seq,
      report.updatedAtMs,
    );
    return true;
  }

  // Monotonic telemetry update from a leaf shard (ignores stale/duplicate reports).
  reportStats(report: ShardStatsReport): boolean {
    const applied = this.tx.transactionSync(() => this.upsertStatsInTx(report));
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
      let didInsert = false;
      if (existing[0] === undefined) {
        this.sql.exec(
          "INSERT INTO keystone_routes (split_key, shard_id) VALUES (?, ?)",
          splitKeyBytes,
          notice.rightShardId,
        );
        didInsert = true;
      }
      if (notice.leftStats !== undefined) {
        this.upsertStatsInTx(notice.leftStats);
      }
      if (notice.rightStats !== undefined) {
        this.upsertStatsInTx(notice.rightStats);
      }
      return didInsert;
    });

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

  // 1-RPC table stats snapshot combining authoritative route ranges with shard telemetry.
  stats(): RouterTableStats {
    const routes = this.snapshot();
    const statRows = this.sql
      .exec(
        `SELECT shard_id, hi, status, row_count, live_bytes, rps, epoch, seq, updated_at
         FROM keystone_shard_stats`,
      )
      .toArray();

    const byShardId = new Map<
      ShardId,
      {
        readonly status: ShardStatus;
        readonly rowCount: number;
        readonly liveBytes: number;
        readonly rps: number;
        readonly epoch: StatsEpoch;
        readonly seq: StatsSeq;
        readonly updatedAtMs: number;
      }
    >();
    for (const row of statRows) {
      byShardId.set(ShardId.parse(toStr(row["shard_id"])), {
        status: toStatus(row["status"]),
        rowCount: toNum(row["row_count"]),
        liveBytes: toNum(row["live_bytes"]),
        rps: toNum(row["rps"]),
        epoch: StatsEpoch.parse(toNum(row["epoch"])),
        seq: StatsSeq.parse(toNum(row["seq"])),
        updatedAtMs: toNum(row["updated_at"]),
      });
    }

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
