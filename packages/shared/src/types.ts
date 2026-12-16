// Domain types and discriminated results for KEYSTONE.

import type {
  ColocationDepth,
  Jurisdiction,
  LamportVersion,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
} from "./brands.js";
import type { EncodedValue, JsonValue } from "./json-value.js";
import type { Cursor, OrderedTerm } from "./term.js";
import type { TupleKey } from "./tuple.js";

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

export type ShardStatus = "unused" | "active" | "splitting" | "merging" | "retired";

export type OutboxOp = "put" | "rm" | "expire";

export type WatchOp = "put" | "rm" | "expire";

export type IndexStatus = "building" | "ready";

export interface OutboxEntry {
  readonly seq: OutboxSeq;
  readonly key: OrderedTerm;
  readonly op: OutboxOp;
  readonly version: LamportVersion;
  readonly value: EncodedValue | null;
}

export interface WatchLogEntry {
  readonly version: LamportVersion;
  readonly key: OrderedTerm;
  readonly op: WatchOp;
  readonly value: EncodedValue | null;
  readonly expiresAtMs: number | null;
}

export type WatchServerFrame =
  | {
      readonly type: "ready";
      readonly shardId: string;
      readonly loHex: string;
      readonly hiHex: string | null;
      readonly rightShardId: string | null;
      readonly currentVersion: number;
    }
  | {
      readonly type: "event";
      readonly shardId: string;
      readonly keyHex: string;
      readonly op: WatchOp;
      readonly version: number;
      readonly value: JsonValue | null;
      readonly expiresAtMs?: number;
    }
  | {
      readonly type: "split";
      readonly shardId: string;
      readonly splitKeyHex: string;
      readonly rightShardId: string;
      readonly resumeVersion: number;
    }
  | {
      readonly type: "moved";
      readonly shardId: string;
      readonly splitKeyHex: string;
      readonly rightShardId: string;
    }
  | {
      readonly type: "resync_required";
      readonly shardId: string;
      readonly currentVersion: number;
      readonly reason: "compacted" | "range_changed";
      readonly hiHex?: string | null;
      readonly rightShardId?: string | null;
    };

export type WatchEvent =
  | {
      readonly type: "put";
      readonly key: TupleKey;
      readonly keyTerm: OrderedTerm;
      readonly value: JsonValue;
      readonly version: LamportVersion;
      readonly expiresAtMs?: number;
    }
  | {
      readonly type: "rm" | "expire";
      readonly key: TupleKey;
      readonly keyTerm: OrderedTerm;
      readonly value: undefined;
      readonly version: LamportVersion;
    }
  | {
      readonly type: "resync_required";
      readonly shardId: ShardId;
      readonly currentVersion: LamportVersion;
      readonly reason: "compacted" | "range_changed";
    };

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
  readonly retiredIntoShardId?: ShardId | null;
}

export interface KvEntry {
  readonly key: OrderedTerm;
  readonly value: EncodedValue;
  readonly version?: LamportVersion;
  readonly expiresAtMs?: number | null;
}

export interface SplitBlobGcEntry {
  readonly r2Key: string;
  readonly state: "pending" | "retired";
  readonly deleteAfterMs: number;
}

export interface SplitCopyPayload {
  readonly lo: OrderedTerm;
  readonly hi: OrderedTerm | null;
  readonly rightShardId: ShardId | null;
  readonly entries: readonly KvEntry[];
  readonly jurisdiction?: Jurisdiction | null;
  readonly colocationDepth?: ColocationDepth | null;
  readonly versionClock?: LamportVersion;
  readonly outboxEnabled?: boolean;
  readonly outbox?: readonly OutboxEntry[];
  readonly blobGc?: readonly SplitBlobGcEntry[];
}

export type ShardPutResult =
  | {
      readonly ok: true;
      readonly swapped: boolean;
      readonly value: EncodedValue | null;
      readonly previous: EncodedValue | null;
      readonly version?: LamportVersion;
      readonly expiresAtMs?: number;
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
  | {
      readonly ok: true;
      readonly found: true;
      readonly value: EncodedValue;
      readonly version: LamportVersion;
      readonly expiresAtMs?: number;
    }
  | { readonly ok: true; readonly found: false }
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
  | { readonly ok: false; readonly code: "RETRY" }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type CoreTxCheck =
  | { readonly kind: "ifAbsent"; readonly key: OrderedTerm }
  | { readonly kind: "ifExists"; readonly key: OrderedTerm }
  | {
      readonly kind: "expected";
      readonly key: OrderedTerm;
      readonly expected: EncodedValue;
      readonly expectedSha256?: string;
    }
  | {
      readonly kind: "expectedVersion";
      readonly key: OrderedTerm;
      readonly expectedVersion: LamportVersion;
    };

export type CoreTxOp =
  | {
      readonly op: "put";
      readonly key: OrderedTerm;
      readonly value: EncodedValue;
      readonly expiresAtMs?: number | null;
      readonly recordOutbox?: boolean;
    }
  | {
      readonly op: "rm";
      readonly key: OrderedTerm;
      readonly recordOutbox?: boolean;
    };

export interface ShardTxConflict {
  readonly checkIndex: number;
  readonly key: OrderedTerm;
  readonly found: boolean;
  readonly value: EncodedValue | null;
  readonly version?: LamportVersion;
  readonly expiresAtMs?: number;
}

export type ShardTxResult =
  | {
      readonly ok: true;
      readonly committed: true;
      readonly version: LamportVersion;
      readonly versions: readonly LamportVersion[];
    }
  | {
      readonly ok: true;
      readonly committed: false;
      readonly conflict: ShardTxConflict;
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

export const DEFAULT_MAX_TX_CHECKS = 64;
export const DEFAULT_MAX_TX_OPS = 64;

export type ShardRmRangeResult =
  | {
      readonly ok: true;
      readonly deleted: number;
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
  | { readonly ok: false; readonly code: "RETRY" }
  | {
      readonly ok: false;
      readonly code: "OVERLOADED";
      readonly reason: OverloadReason;
      readonly retryAfterMs: number;
    };

export type ShardDropResult =
  | {
      readonly ok: true;
      readonly deletedRows: number;
      readonly rightShardId: ShardId | null;
    }
  | { readonly ok: false; readonly code: "RETRY" };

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
  | { readonly ok: false; readonly code: "RETRY" }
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
  readonly splitVersion?: LamportVersion;
  readonly leftStats?: ShardStatsReport;
  readonly rightStats?: ShardStatsReport;
}

export interface MergeNotice {
  readonly leftShardId: ShardId;
  readonly retiredShardId: ShardId;
  readonly mergedKey: OrderedTerm;
  readonly newHi: OrderedTerm | null;
  readonly leftStats?: ShardStatsReport;
}

export interface MergeCandidate {
  readonly leftShardId: ShardId;
  readonly rightShardId: ShardId;
  readonly mergedKey: OrderedTerm;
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
  readonly watchLogMaxRows: number;
  readonly ttlReapBatchSize: number;
  readonly ttlAlarmCoalesceMs: number;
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
export const DEFAULT_WATCH_LOG_MAX_ROWS = 1_024;
export const DEFAULT_TTL_REAP_BATCH_SIZE = 256;
export const DEFAULT_TTL_ALARM_COALESCE_MS = 5_000;

export const DEFAULT_SHARD_CONFIG: KeystoneShardConfig = {
  splitBytes: DEFAULT_SPLIT_BYTES,
  maxBytes: DEFAULT_MAX_SHARD_BYTES,
  maxRps: DEFAULT_MAX_RPS,
  splitRows: null,
  splitCooldownMs: DEFAULT_SPLIT_COOLDOWN_MS,
  maxLatenessMs: DEFAULT_MAX_LATENESS_MS,
  rpsWindowSeconds: DEFAULT_RPS_WINDOW_SECONDS,
  maxOutboxRows: DEFAULT_MAX_OUTBOX_ROWS,
  watchLogMaxRows: DEFAULT_WATCH_LOG_MAX_ROWS,
  ttlReapBatchSize: DEFAULT_TTL_REAP_BATCH_SIZE,
  ttlAlarmCoalesceMs: DEFAULT_TTL_ALARM_COALESCE_MS,
};
