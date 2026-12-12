// Reusable Durability-backed automatic multi-shard outbox drainer DO (1 DO per file).
//
// Subclass this Durable Object in a consumer Worker and implement `openIndexedTable`
// to automatically drain `keystone_outbox` across all shards of a table into declarative
// secondary index tables with:
//   - Durability alarm scheduling + exponential backoff retries on transient RPC faults
//   - Burst coalescing via persisted SQLite generation IDs (hibernation-safe, zero lost wakes)
//   - Strict apply-before-ack discipline (proved in `spec/keystone-index.spock`)
//   - Automatic self-continuation when a full batch is processed

import type { DrainOutboxResult } from "@keystonedb/client";
import { Jurisdiction, TableName } from "@keystonedb/shared";
import { DurableObject } from "cloudflare:workers";
import {
  Durability,
  type DurableCall,
  DuplicateDurableCallError,
  DuplicateDurablePayloadError,
} from "durability";

const DEFAULT_DRAIN_BATCH_SIZE = 100;
const DEFAULT_DRAIN_DEBOUNCE_MS = 50;
const DEFAULT_MAX_RETRIES = 10;
const DRAINER_NAME_PREFIX = "keystone:drainer:";

export interface KeystoneDrainableTable {
  drainOutbox(batchSize?: number): Promise<DrainOutboxResult>;
}

interface DrainJobPayload {
  readonly table: string;
  readonly jurisdiction: string | null;
  readonly batchSize: number;
}

export abstract class KeystoneOutboxDrainerDO<Env = unknown> extends DurableObject<Env> {
  static nameFor(table: TableName | string): string {
    return `${DRAINER_NAME_PREFIX}${TableName.parse(table)}`;
  }

  private readonly jobs: Durability<{
    drain: (call: DurableCall<DrainJobPayload>) => Promise<DrainOutboxResult>;
  }>;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    // Read-only fast path so cold wakes don't take a SQLite write lock when table exists.
    const hasStateTable =
      this.ctx.storage.sql
        .exec(
          "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'keystone_drainer_state' LIMIT 1",
        )
        .toArray().length > 0;
    if (!hasStateTable) {
      this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS keystone_drainer_state (
          scope TEXT PRIMARY KEY,
          generation INTEGER NOT NULL DEFAULT 0
        ) WITHOUT ROWID;
      `);
    }
    this.jobs = new Durability({
      context: this.ctx,
      retries: { maxAttempts: this.maxDrainAttempts() },
      handlers: {
        drain: async ({ payload }: DurableCall<DrainJobPayload>) => {
          const table = TableName.parse(payload.table);
          const jurisdiction = Jurisdiction.parseNullable(payload.jurisdiction);
          // Bump persisted generation BEFORE draining so any write racing with this drain
          // schedules a fresh durable follow-up instead of coalescing onto the active run.
          this.bumpGeneration(table, jurisdiction);
          const indexed = this.openIndexedTable(table, jurisdiction);
          let result: DrainOutboxResult;
          try {
            result = await indexed.drainOutbox(payload.batchSize);
          } finally {
            this.disposeHandle(indexed);
          }
          // Self-continue immediately when a full batch was processed so backlog drains promptly.
          if (result.eventsProcessed >= payload.batchSize) {
            await this.enqueueDrain(table, jurisdiction, payload.batchSize, 0);
          }
          return result;
        },
      },
    });
  }

  protected abstract openIndexedTable(
    table: TableName,
    jurisdiction: Jurisdiction | null,
  ): KeystoneDrainableTable;

  protected drainBatchSize(): number {
    return DEFAULT_DRAIN_BATCH_SIZE;
  }

  protected drainDebounceMs(): number {
    return DEFAULT_DRAIN_DEBOUNCE_MS;
  }

  protected maxDrainAttempts(): number {
    return DEFAULT_MAX_RETRIES;
  }

  // Coalesced durable wake called by KeystoneShardDO or consumer Workers after outbox mutations.
  async notifyPending(table: string, jurisdiction?: string | null): Promise<boolean> {
    const parsedTable = TableName.parse(table);
    const parsedJurisdiction = Jurisdiction.parseNullable(jurisdiction);
    return this.enqueueDrain(
      parsedTable,
      parsedJurisdiction,
      this.drainBatchSize(),
      this.drainDebounceMs(),
    );
  }

  // Immediate synchronous drain across all shards (useful for admin tools, tests, or low-latency sweeps).
  async drainNow(
    table: string,
    jurisdiction?: string | null,
    batchSize?: number,
  ): Promise<DrainOutboxResult> {
    const parsedTable = TableName.parse(table);
    const parsedJurisdiction = Jurisdiction.parseNullable(jurisdiction);
    const indexed = this.openIndexedTable(parsedTable, parsedJurisdiction);
    try {
      return await indexed.drainOutbox(batchSize ?? this.drainBatchSize());
    } finally {
      this.disposeHandle(indexed);
    }
  }

  override async alarm(info?: AlarmInvocationInfo): Promise<void> {
    await this.jobs.alarm(info);
  }

  private disposeHandle(handle: unknown): void {
    if (typeof handle !== "object" || handle === null) return;
    const disposeFn: unknown = Reflect.get(handle, Symbol.dispose);
    if (typeof disposeFn === "function") {
      Reflect.apply(disposeFn, handle, []);
    }
  }

  private scopeKey(table: TableName, jurisdiction: Jurisdiction | null): string {
    return `${jurisdiction ?? "global"}:${table}`;
  }

  private currentGeneration(table: TableName, jurisdiction: Jurisdiction | null): number {
    const scope = this.scopeKey(table, jurisdiction);
    const rows = this.ctx.storage.sql
      .exec<{ generation: number }>(
        "SELECT generation FROM keystone_drainer_state WHERE scope = ?",
        scope,
      )
      .toArray();
    return rows[0]?.generation ?? 0;
  }

  private bumpGeneration(table: TableName, jurisdiction: Jurisdiction | null): number {
    const scope = this.scopeKey(table, jurisdiction);
    const next = this.currentGeneration(table, jurisdiction) + 1;
    this.ctx.storage.sql.exec(
      `INSERT INTO keystone_drainer_state (scope, generation) VALUES (?, ?)
       ON CONFLICT(scope) DO UPDATE SET generation = excluded.generation`,
      scope,
      next,
    );
    return next;
  }

  private async enqueueDrain(
    table: TableName,
    jurisdiction: Jurisdiction | null,
    batchSize: number,
    delayMs: number,
  ): Promise<boolean> {
    const scope = this.scopeKey(table, jurisdiction);
    const generation = this.currentGeneration(table, jurisdiction);
    const callId = `drain:${scope}:${generation}`;
    try {
      await this.jobs.drain({
        id: callId,
        ...(delayMs > 0 ? { delay: delayMs } : {}),
        payload: { table, jurisdiction, batchSize },
      });
      return true;
    } catch (err) {
      if (err instanceof DuplicateDurableCallError || err instanceof DuplicateDurablePayloadError) {
        return false; // already durably scheduled for this generation
      }
      throw err;
    }
  }
}
