// Domain types and discriminated results for KEYSTONE.

import type {
  Jurisdiction,
  LamportVersion,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
} from "./brands.js";
import type { EncodedValue } from "./json-value.js";
import type { Cursor, OrderedTerm } from "./term.js";

export type SqlValue = string | number | Uint8Array | ArrayBuffer | null;

// Minimal SQLite storage surface shared by Cloudflare DurableObjectStorage.sql
// and local bun:sqlite / Node SQLite test adapters.
export interface KeystoneSqlStorage {
  exec(
    query: string,
    ...bindings: SqlValue[]
  ): { toArray(): Record<string, unknown>[]; one(): Record<string, unknown> };
  readonly databaseSize?: number;
}

export interface KeystoneTransactionHost {
  transactionSync<T>(fn: () => T): T;
}

export type ShardStatus = "unused" | "active" | "splitting";

export type OutboxOp = "put" | "rm";

export type IndexStatus = "building" | "ready";

export interface OutboxEntry {
  readonly seq: OutboxSeq;
  readonly key: OrderedTerm;
  readonly op: OutboxOp;
  readonly version: LamportVersion;
  readonly value: EncodedValue | null;
}

export type OverloadReason =
  | "SHARD_SIZE_LIMIT"
  | "QUEUE_LATENESS"
  | "RUNTIME_OVERLOADED"
  | "OUTBOX_BACKPRESSURE";

export type SplitTrigger = "size" | "rps" | "manual";

export interface SplitIntent {
  readonly mid: OrderedTerm;
  readonly rightShardId: ShardId;
}

export interface ShardMeta {
  readonly status: ShardStatus;
  readonly lo: OrderedTerm; // inclusive lower bound (OrderedTerm.EMPTY = -infinity)
  readonly hi: OrderedTerm | null; // exclusive upper bound (null = +infinity)
  readonly rightShardId: ShardId | null;
  readonly split: SplitIntent | null;
}

export interface KvEntry {
  readonly key: OrderedTerm;
  readonly value: EncodedValue;
}

export interface SplitCopyPayload {
  readonly lo: OrderedTerm;
  readonly hi: OrderedTerm | null;
  readonly rightShardId: ShardId | null;
  readonly entries: readonly KvEntry[];
  readonly jurisdiction?: Jurisdiction | null;
  readonly versionClock?: LamportVersion;
  readonly outboxEnabled?: boolean;
  readonly outbox?: readonly OutboxEntry[];
}

export type ShardPutResult =
  | {
      readonly ok: true;
      readonly swapped: boolean;
      readonly value: EncodedValue | null;
      readonly previous: EncodedValue | null;
      readonly version?: LamportVersion;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: OrderedTerm;
      readonly rightShardId: ShardId;
    }
  | { readonly ok: false; readonly code: "RETRY" }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type ShardRmResult =
  | {
      readonly ok: true;
      readonly deleted: boolean;
      readonly previous: EncodedValue | null;
      readonly version?: LamportVersion;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: OrderedTerm;
      readonly rightShardId: ShardId;
    }
  | { readonly ok: false; readonly code: "RETRY" }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type ShardGetResult =
  | { readonly ok: true; readonly found: true; readonly value: EncodedValue }
  | { readonly ok: true; readonly found: false }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: OrderedTerm;
      readonly rightShardId: ShardId;
    }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type ShardScanPageResult =
  | {
      readonly ok: true;
      readonly entries: readonly KvEntry[];
      readonly nextCursor: Cursor | null;
      readonly nextShardId: ShardId | null;
      readonly shardLo: OrderedTerm;
      readonly shardHi: OrderedTerm | null;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: OrderedTerm;
      readonly rightShardId: ShardId;
    }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type ShardCountRangeResult =
  | {
      readonly ok: true;
      readonly count: number;
      readonly nextCursor: Cursor | null;
      readonly nextShardId: ShardId | null;
      readonly shardHi: OrderedTerm | null;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: OrderedTerm;
      readonly rightShardId: ShardId;
    }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export interface ShardStatsReport {
  readonly shardId: ShardId;
  readonly lo: OrderedTerm;
  readonly hi: OrderedTerm | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: StatsEpoch;
  readonly seq: StatsSeq;
  readonly updatedAtMs: number;
}

export interface RouterShardSummary {
  readonly shardId: ShardId;
  readonly splitKey: OrderedTerm;
  readonly hi: OrderedTerm | null;
  readonly rightShardId: ShardId | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: StatsEpoch;
  readonly seq: StatsSeq;
  readonly updatedAtMs: number;
}

export interface RouterTableStats {
  readonly rootId: ShardId;
  readonly routeCount: number;
  readonly totalRows: number;
  readonly totalLiveBytes: number;
  readonly totalRps: number;
  readonly shards: readonly RouterShardSummary[];
}

export interface RouteEntry {
  readonly splitKey: OrderedTerm;
  readonly shardId: ShardId;
}

export interface SplitNotice {
  readonly splitKey: OrderedTerm;
  readonly rightShardId: ShardId;
  readonly leftStats?: ShardStatsReport;
  readonly rightStats?: ShardStatsReport;
}

export interface KeystoneShardConfig {
  readonly splitBytes: number;
  readonly maxBytes: number;
  readonly maxRps: number;
  readonly splitRows: number | null;
  readonly splitCooldownMs: number;
  readonly maxLatenessMs: number;
  readonly rpsWindowSeconds: number;
  readonly maxOutboxRows: number;
}

const MEBIBYTE = 1024 * 1024;
const GIBIBYTE = 1024 * MEBIBYTE;

export const DEFAULT_SPLIT_BYTES = 512 * MEBIBYTE;
export const DEFAULT_MAX_SHARD_BYTES = GIBIBYTE;
export const DEFAULT_MAX_RPS = 300;
export const DEFAULT_SPLIT_COOLDOWN_MS = 10_000;
export const DEFAULT_MAX_LATENESS_MS = 2_000;
export const DEFAULT_RPS_WINDOW_SECONDS = 5;
export const DEFAULT_MAX_OUTBOX_ROWS = 10_000;

export const DEFAULT_SHARD_CONFIG: KeystoneShardConfig = {
  splitBytes: DEFAULT_SPLIT_BYTES,
  maxBytes: DEFAULT_MAX_SHARD_BYTES,
  maxRps: DEFAULT_MAX_RPS,
  splitRows: null,
  splitCooldownMs: DEFAULT_SPLIT_COOLDOWN_MS,
  maxLatenessMs: DEFAULT_MAX_LATENESS_MS,
  rpsWindowSeconds: DEFAULT_RPS_WINDOW_SECONDS,
  maxOutboxRows: DEFAULT_MAX_OUTBOX_ROWS,
};
