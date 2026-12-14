// Cloudflare Durable Object wrapping KeystoneRouterCore (1 DO per file).
// Grow-only CRDT routing map proved in spec/keystone-router.spock.

import {
  ColocationDepth,
  Cursor,
  fromWireMergeNotice,
  fromWireShardStatsReport,
  fromWireSplitNotice,
  Jurisdiction,
  KeystoneColocationError,
  ShardId,
  TableName,
  toWireRouteEntry,
  toWireRouterTableStats,
  type KeystoneSqlStorage,
  type WireMergeNotice,
  type WireRouteEntry,
  type WireRouterTableStats,
  type WireShardStatsReport,
  type WireSplitNotice,
} from "@keystonedb/shared";
import { DurableObject } from "cloudflare:workers";
import type { KeystoneMigrationStorage, DurabilityMigrationResult } from "./migrations.js";
import { KeystoneRouterCore } from "./router-core.js";
import { KeystoneShardCore } from "./shard-core.js";

const ROUTER_NAME_PREFIX = "keystone:router:";

export interface KeystoneRouterEnv {
  readonly KEYSTONE_SHARD: DurableObjectNamespace;
}

export class KeystoneRouterDO extends DurableObject<KeystoneRouterEnv> {
  static nameFor(table: TableName | string): string {
    return KeystoneRouterCore.nameFor(table);
  }

  static migrate(
    storage: KeystoneMigrationStorage,
    target?: string | null,
  ): DurabilityMigrationResult {
    return KeystoneRouterCore.migrate(storage, target);
  }

  private core: KeystoneRouterCore | null = null;
  private cachedTableName: TableName | null = null;
  private cachedColocationDepth: ColocationDepth | null = null;

  constructor(ctx: DurableObjectState, env: KeystoneRouterEnv) {
    super(ctx, env);
    KeystoneRouterCore.migrate(this.ctx.storage);
  }

  private shardNamespace(jurisdiction: Jurisdiction | null): DurableObjectNamespace {
    return jurisdiction !== null
      ? this.env.KEYSTONE_SHARD.jurisdiction(jurisdiction)
      : this.env.KEYSTONE_SHARD;
  }

  private resolveTableMeta(
    sql: KeystoneSqlStorage,
    explicitTable?: string,
    explicitJurisdiction?: string | null,
    explicitColocationDepth?: number | null,
  ): {
    readonly table: TableName;
    readonly jurisdiction: Jurisdiction | null;
    readonly colocationDepth: ColocationDepth | null;
  } {
    const rows = sql
      .exec(
        "SELECT table_name, jurisdiction, colocation_depth FROM keystone_router_meta WHERE id = 1",
      )
      .toArray();
    const persistedTable = rows[0]?.["table_name"];
    const persistedJurisdiction = rows[0]?.["jurisdiction"];
    const rawPersistedDepth = rows[0]?.["colocation_depth"];
    const persistedDepth =
      typeof rawPersistedDepth === "number" ? ColocationDepth.parse(rawPersistedDepth) : null;
    const parsedExplicitJurisdiction = Jurisdiction.parseNullable(explicitJurisdiction);
    const parsedExplicitDepth = ColocationDepth.parseNullable(explicitColocationDepth);
    if (typeof persistedTable === "string" && persistedTable.length > 0) {
      const resolvedJurisdiction =
        typeof persistedJurisdiction === "string" && persistedJurisdiction.length > 0
          ? Jurisdiction.parse(persistedJurisdiction)
          : parsedExplicitJurisdiction;
      if (persistedJurisdiction == null && parsedExplicitJurisdiction !== null) {
        sql.exec(
          "UPDATE keystone_router_meta SET jurisdiction = COALESCE(jurisdiction, ?) WHERE id = 1",
          parsedExplicitJurisdiction,
        );
      }
      if (
        persistedDepth !== null &&
        parsedExplicitDepth !== null &&
        persistedDepth !== parsedExplicitDepth
      ) {
        throw new KeystoneColocationError(
          `Table "${persistedTable}" has immutable colocationDepth=${persistedDepth}, cannot open with colocationDepth=${parsedExplicitDepth}`,
        );
      }
      const resolvedDepth = persistedDepth ?? parsedExplicitDepth;
      if (persistedDepth === null && parsedExplicitDepth !== null) {
        sql.exec(
          "UPDATE keystone_router_meta SET colocation_depth = COALESCE(colocation_depth, ?) WHERE id = 1",
          parsedExplicitDepth,
        );
      }
      return {
        table: TableName.parse(persistedTable),
        jurisdiction: resolvedJurisdiction,
        colocationDepth: resolvedDepth,
      };
    }

    const doName = this.ctx.id.name;
    const derived =
      doName !== undefined && doName.startsWith(ROUTER_NAME_PREFIX)
        ? doName.slice(ROUTER_NAME_PREFIX.length)
        : undefined;
    const resolvedTable = TableName.parse(explicitTable ?? derived ?? TableName.DEFAULT);
    sql.exec(
      "INSERT OR IGNORE INTO keystone_router_meta (id, table_name, jurisdiction, colocation_depth) VALUES (1, ?, ?, ?)",
      resolvedTable,
      parsedExplicitJurisdiction,
      parsedExplicitDepth,
    );
    return {
      table: resolvedTable,
      jurisdiction: parsedExplicitJurisdiction,
      colocationDepth: parsedExplicitDepth,
    };
  }

  private ensureCore(
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): KeystoneRouterCore {
    if (this.core === null) {
      const sql: KeystoneSqlStorage = this.ctx.storage.sql;
      const meta = this.resolveTableMeta(sql, table, jurisdiction, colocationDepth);
      const rootShardId = ShardId.fromDoId(
        this.shardNamespace(meta.jurisdiction).idFromName(KeystoneShardCore.rootName(meta.table)),
      );
      this.core = new KeystoneRouterCore(rootShardId, sql, this.ctx.storage);
      this.cachedTableName = meta.table;
      this.cachedColocationDepth = meta.colocationDepth;
    } else if (colocationDepth !== undefined && colocationDepth !== null) {
      const parsed = ColocationDepth.parse(colocationDepth);
      if (this.cachedColocationDepth === parsed) {
        return this.core;
      }
      if (this.cachedColocationDepth !== null) {
        throw new KeystoneColocationError(
          `Table "${this.cachedTableName ?? table ?? TableName.DEFAULT}" has immutable colocationDepth=${this.cachedColocationDepth}, cannot open with colocationDepth=${parsed}`,
        );
      }
      const meta = this.resolveTableMeta(this.ctx.storage.sql, table, jurisdiction, parsed);
      this.cachedColocationDepth = meta.colocationDepth;
    }
    return this.core;
  }

  initTable(table: string, jurisdiction?: string | null, colocationDepth?: number | null): void {
    this.ensureCore(table, jurisdiction, colocationDepth);
  }

  applyNotice(notice: WireSplitNotice, table?: string, jurisdiction?: string | null): boolean {
    return this.ensureCore(table, jurisdiction).applyNotice(fromWireSplitNotice(notice));
  }

  applyMergeNotice(notice: WireMergeNotice, table?: string, jurisdiction?: string | null): boolean {
    return this.ensureCore(table, jurisdiction).applyMergeNotice(fromWireMergeNotice(notice));
  }

  reportStats(report: WireShardStatsReport, table?: string, jurisdiction?: string | null): boolean {
    const core = this.ensureCore(table, jurisdiction);
    const parsed = fromWireShardStatsReport(report);
    const accepted = core.reportStats(parsed);
    // Piggyback zero-copy empty-shard reclamation on existing stats telemetry (0 idle cost):
    // when an active non-root shard reports 0 rows, nudge its left sibling in the background.
    if (accepted && parsed.status === "active" && parsed.rowCount === 0 && !parsed.lo.isEmpty()) {
      const candidate = core.findMergeCandidate(Date.now(), 0);
      if (candidate !== null && candidate.rightShardId === parsed.shardId) {
        const resolvedJurisdiction = Jurisdiction.parseNullable(jurisdiction);
        const shardNs = this.shardNamespace(resolvedJurisdiction);
        const leftStub = shardNs.get(shardNs.idFromString(candidate.leftShardId)) as unknown as {
          mergeRightNow?: (tbl?: string) => Promise<WireMergeNotice | null>;
        };
        if (typeof leftStub.mergeRightNow === "function") {
          const tbl = this.cachedTableName ?? table;
          this.ctx.waitUntil(leftStub.mergeRightNow(tbl).catch(() => null));
        }
      }
    }
    return accepted;
  }

  mergeCandidate(
    minCooldownMs = 0,
    table?: string,
    jurisdiction?: string | null,
  ): {
    readonly leftShardId: string;
    readonly rightShardId: string;
    readonly mergedKey: Uint8Array;
  } | null {
    const candidate = this.ensureCore(table, jurisdiction).findMergeCandidate(
      Date.now(),
      minCooldownMs,
    );
    if (candidate === null) return null;
    return {
      leftShardId: candidate.leftShardId,
      rightShardId: candidate.rightShardId,
      mergedKey: candidate.mergedKey.toBytes(),
    };
  }

  lookup(
    target: Uint8Array,
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): WireRouteEntry {
    return toWireRouteEntry(
      this.ensureCore(table, jurisdiction, colocationDepth).lookup(Cursor.fromBytes(target)),
    );
  }

  snapshot(
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): readonly WireRouteEntry[] {
    return this.ensureCore(table, jurisdiction, colocationDepth).snapshot().map(toWireRouteEntry);
  }

  resetTable(table?: string, jurisdiction?: string | null): void {
    const core = this.ensureCore(table, jurisdiction);
    core.resetTable();
    this.ctx.storage.sql.exec(
      "UPDATE keystone_router_meta SET colocation_depth = NULL WHERE id = 1",
    );
    this.cachedColocationDepth = null;
  }

  stats(
    table?: string,
    jurisdiction?: string | null,
    colocationDepth?: number | null,
  ): WireRouterTableStats {
    return toWireRouterTableStats(this.ensureCore(table, jurisdiction, colocationDepth).stats());
  }
}
