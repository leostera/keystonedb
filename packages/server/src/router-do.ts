// Cloudflare Durable Object wrapping KeystoneRouterCore (1 DO per file).
// Grow-only CRDT routing map proved in spec/keystone-router.spock.

import {
  Cursor,
  fromWireShardStatsReport,
  fromWireSplitNotice,
  Jurisdiction,
  ShardId,
  TableName,
  toWireRouteEntry,
  toWireRouterTableStats,
  type KeystoneSqlStorage,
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
  ): { readonly table: TableName; readonly jurisdiction: Jurisdiction | null } {
    const rows = sql
      .exec("SELECT table_name, jurisdiction FROM keystone_router_meta WHERE id = 1")
      .toArray();
    const persistedTable = rows[0]?.["table_name"];
    const persistedJurisdiction = rows[0]?.["jurisdiction"];
    const parsedExplicitJurisdiction = Jurisdiction.parseNullable(explicitJurisdiction);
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
      return {
        table: TableName.parse(persistedTable),
        jurisdiction: resolvedJurisdiction,
      };
    }

    const doName = this.ctx.id.name;
    const derived =
      doName !== undefined && doName.startsWith(ROUTER_NAME_PREFIX)
        ? doName.slice(ROUTER_NAME_PREFIX.length)
        : undefined;
    const resolvedTable = TableName.parse(explicitTable ?? derived ?? TableName.DEFAULT);
    sql.exec(
      "INSERT OR IGNORE INTO keystone_router_meta (id, table_name, jurisdiction) VALUES (1, ?, ?)",
      resolvedTable,
      parsedExplicitJurisdiction,
    );
    return { table: resolvedTable, jurisdiction: parsedExplicitJurisdiction };
  }

  private ensureCore(table?: string, jurisdiction?: string | null): KeystoneRouterCore {
    if (this.core === null) {
      const sql: KeystoneSqlStorage = this.ctx.storage.sql;
      const meta = this.resolveTableMeta(sql, table, jurisdiction);
      const rootShardId = ShardId.fromDoId(
        this.shardNamespace(meta.jurisdiction).idFromName(KeystoneShardCore.rootName(meta.table)),
      );
      this.core = new KeystoneRouterCore(rootShardId, sql, this.ctx.storage);
    }
    return this.core;
  }

  initTable(table: string, jurisdiction?: string | null): void {
    this.ensureCore(table, jurisdiction);
  }

  applyNotice(notice: WireSplitNotice, table?: string, jurisdiction?: string | null): boolean {
    return this.ensureCore(table, jurisdiction).applyNotice(fromWireSplitNotice(notice));
  }

  reportStats(report: WireShardStatsReport, table?: string, jurisdiction?: string | null): boolean {
    return this.ensureCore(table, jurisdiction).reportStats(fromWireShardStatsReport(report));
  }

  lookup(target: Uint8Array, table?: string, jurisdiction?: string | null): WireRouteEntry {
    return toWireRouteEntry(this.ensureCore(table, jurisdiction).lookup(Cursor.fromBytes(target)));
  }

  snapshot(table?: string, jurisdiction?: string | null): readonly WireRouteEntry[] {
    return this.ensureCore(table, jurisdiction).snapshot().map(toWireRouteEntry);
  }

  stats(table?: string, jurisdiction?: string | null): WireRouterTableStats {
    return toWireRouterTableStats(this.ensureCore(table, jurisdiction).stats());
  }
}
