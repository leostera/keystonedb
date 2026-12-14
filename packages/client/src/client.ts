// KEYSTONE Worker client with automatic MOVED healing, overload/split backoff, and keyset scans.

import {
  ColocationDepth,
  Cursor,
  DEFAULT_MAX_TX_CHECKS,
  DEFAULT_MAX_TX_OPS,
  KeystoneColocationError,
  KeystoneInvalidScanLimitError,
  KeystoneMaxHopsExceededError,
  KeystoneOverloadedError,
  KeystoneRetriesExceededError,
  KEYSTONE_TRACE,
  EncodedValue,
  fromWireCountRangeResult,
  fromWireDropShardResult,
  fromWireGetResult,
  fromWirePutResult,
  fromWireRmRangeResult,
  fromWireRmResult,
  fromWireRouteEntry,
  fromWireScanPageResult,
  fromWireTxResult,
  LamportVersion,
  OrderedTerm,
  ScanCursor,
  type JsonValue,
  type OverloadReason,
  type ScanDirection,
  type ShardId,
  type TupleKey,
  type WireBatchPutEntry,
  type WireBatchRmEntry,
  type WireCountRangeResult,
  type WireDropShardResult,
  type WireGetResult,
  type WirePutResult,
  type WireRmRangeResult,
  type WireRmResult,
  type WireRouteEntry,
  type WireScanPageResult,
  type WireTxCheck,
  type WireTxOp,
  type WireTxResult,
} from "@keystonedb/shared";
import { createBackoffDelay, DEFAULT_BACKOFF_CONFIG, type BackoffConfig } from "./backoff-delay.js";
import { IsolateRouteCache } from "./route-cache.js";
import {
  KeystoneWatchStream,
  resolvePrefixBounds,
  type ShardWatchQuery,
  type WatchOptions,
} from "./watch.js";

const RUNTIME_OVERLOAD_RETRY_AFTER_MS = 1_000;

// Cloudflare's runtime marks DO overload refusals with `overloaded: true` before the DO runs.
function turnedAwayByRuntime(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "overloaded" in error &&
    error.overloaded === true
  );
}

export interface KeystoneShardClientStub {
  put(
    key: Uint8Array,
    value: Uint8Array,
    expected?: Uint8Array | null,
    issuedAt?: number,
    recordOutbox?: boolean,
    expiresAtMs?: number | null,
    expectedVersion?: number,
  ): Promise<WirePutResult>;
  batchPut?(
    entries: readonly WireBatchPutEntry[],
    issuedAt?: number,
  ): Promise<readonly WirePutResult[]>;
  tx?(
    group: Uint8Array,
    checks: readonly WireTxCheck[],
    ops: readonly WireTxOp[],
    issuedAt?: number,
  ): Promise<WireTxResult>;
  get(key: Uint8Array, issuedAt?: number): Promise<WireGetResult>;
  batchGet?(keys: readonly Uint8Array[], issuedAt?: number): Promise<readonly WireGetResult[]>;
  rm(
    key: Uint8Array,
    expected?: Uint8Array,
    issuedAt?: number,
    recordOutbox?: boolean,
    expectedVersion?: number,
  ): Promise<WireRmResult>;
  batchRm?(
    entries: readonly WireBatchRmEntry[],
    issuedAt?: number,
  ): Promise<readonly WireRmResult[]>;
  rmRange?(
    startBound: Uint8Array,
    endBound: Uint8Array | null,
    limit: number,
    issuedAt?: number,
    recordOutbox?: boolean,
  ): Promise<WireRmRangeResult>;
  dropShard?(): Promise<WireDropShardResult>;
  scanPage(
    cursor: Uint8Array,
    endBound: Uint8Array | null,
    limit: number,
    issuedAt?: number,
    traceScanId?: number,
    direction?: ScanDirection,
  ): Promise<WireScanPageResult>;
  countRange?(
    cursor: Uint8Array,
    endBound: Uint8Array | null,
    issuedAt?: number,
    traceCountId?: number,
  ): Promise<WireCountRangeResult>;
  openWatch?(query: ShardWatchQuery): Promise<WebSocket>;
}

export interface KeystoneRouterClientStub {
  snapshot(): Promise<readonly WireRouteEntry[]>;
  resetTable?(): Promise<void> | void;
}

export type PutCondition =
  | { readonly ifAbsent: true }
  | { readonly expected: JsonValue }
  | { readonly expectedVersion: LamportVersion | number };

export type RmCondition =
  | { readonly ifExists: true }
  | { readonly expected: JsonValue }
  | { readonly expectedVersion: LamportVersion | number };

export interface PutOptions {
  readonly ifAbsent?: true;
  readonly expected?: JsonValue;
  readonly expectedVersion?: LamportVersion | number;
  readonly ttlMs?: number;
  readonly expiresAtMs?: number;
  readonly recordOutbox?: boolean;
}

export interface BatchPutItem {
  readonly key: TupleKey | OrderedTerm;
  readonly value: JsonValue;
  readonly options?: PutOptions;
}

export interface RmOptions {
  readonly ifExists?: true;
  readonly expected?: JsonValue;
  readonly expectedVersion?: LamportVersion | number;
  readonly recordOutbox?: boolean;
}

export interface BatchRmItem {
  readonly key: TupleKey | OrderedTerm;
  readonly options?: RmOptions;
}

export interface RmRangeOptions {
  readonly limit?: number;
  readonly recordOutbox?: boolean;
}

export interface RmRangeResult {
  readonly deleted: number;
  readonly hasMore: boolean;
}

export interface DropTableResult {
  readonly shardsDropped: number;
  readonly deletedRows: number;
}

export type TxCheck =
  | { readonly key: TupleKey | OrderedTerm; readonly ifAbsent: true }
  | { readonly key: TupleKey | OrderedTerm; readonly ifExists: true }
  | { readonly key: TupleKey | OrderedTerm; readonly expected: JsonValue }
  | {
      readonly key: TupleKey | OrderedTerm;
      readonly expectedVersion: LamportVersion | number;
    };

export type TxOp =
  | {
      readonly op: "put";
      readonly key: TupleKey | OrderedTerm;
      readonly value: JsonValue;
      readonly ttlMs?: number;
      readonly expiresAtMs?: number;
      readonly recordOutbox?: boolean;
    }
  | {
      readonly op: "rm";
      readonly key: TupleKey | OrderedTerm;
      readonly recordOutbox?: boolean;
    };

export interface TxRequest {
  readonly group?: TupleKey | OrderedTerm;
  readonly checks?: readonly TxCheck[];
  readonly ops: readonly TxOp[];
  readonly recordOutbox?: boolean;
}

export interface TxConflict {
  readonly checkIndex: number;
  readonly key: TupleKey;
  readonly found: boolean;
  readonly value?: JsonValue;
  readonly version?: LamportVersion;
  readonly expiresAtMs?: number;
}

export type TxResult =
  | {
      readonly committed: true;
      readonly version: LamportVersion;
      readonly versions: readonly LamportVersion[];
    }
  | {
      readonly committed: false;
      readonly conflict: TxConflict;
    };

export interface PutResult {
  readonly swapped: boolean;
  readonly value: JsonValue | undefined;
  readonly previous: JsonValue | undefined;
  readonly version?: LamportVersion;
  readonly expiresAtMs?: number;
}

export interface GetFoundResult {
  readonly found: true;
  readonly value: JsonValue;
  readonly version: LamportVersion;
  readonly expiresAtMs?: number;
}

export interface GetMissingResult {
  readonly found: false;
  readonly value: undefined;
  readonly version?: undefined;
}

export type GetResult = GetFoundResult | GetMissingResult;

export interface RmResult {
  readonly deleted: boolean;
  readonly previous: JsonValue | undefined;
  readonly version?: LamportVersion;
}

export interface ScanItem {
  readonly key: OrderedTerm;
  readonly value: JsonValue;
}

export interface ScanResult {
  readonly entries: readonly ScanItem[];
  readonly cursor: ScanCursor | null;
}

export interface ScanOptions {
  readonly limit?: number;
  readonly direction?: ScanDirection;
  readonly traceScanId?: number;
}

export interface CountResult {
  readonly count: number;
}

export interface CountOptions {
  readonly traceCountId?: number;
}

export interface KeystoneClientConfig {
  readonly defaultScanLimit: number;
  readonly maxHops: number;
  readonly maxRetries: number;
  readonly routerRefreshAfterMoves: number;
  readonly backoff: BackoffConfig;
}

export const DEFAULT_CLIENT_CONFIG: KeystoneClientConfig = {
  defaultScanLimit: 100,
  maxHops: 64,
  maxRetries: 20,
  routerRefreshAfterMoves: 2,
  backoff: DEFAULT_BACKOFF_CONFIG,
};

export interface KeystoneClientOptions {
  readonly rootShardId: ShardId;
  readonly getShard: (shardId: ShardId) => KeystoneShardClientStub;
  readonly router?: KeystoneRouterClientStub;
  readonly cache?: IsolateRouteCache;
  readonly tableName?: string;
  readonly colocationDepth?: ColocationDepth | number;
  readonly defaultScanLimit?: number;
  readonly maxHops?: number;
  readonly maxRetries?: number;
  readonly routerRefreshAfterMoves?: number;
  readonly backoff?: Partial<BackoffConfig>;
  readonly onRetryDelay?: (attempt: number) => Promise<void>;
}

const DEFAULT_RM_RANGE_CHUNK_SIZE = 512;

function formatKeyContext(tableName: string | undefined, key: TupleKey | OrderedTerm): string {
  let keyLabel: string;
  try {
    const tuple = key instanceof OrderedTerm ? key.decode() : key;
    keyLabel = JSON.stringify(tuple, (_k, v: unknown) =>
      typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `Uint8Array(${v.byteLength})` : v,
    );
  } catch {
    keyLabel = "[key]";
  }
  return tableName !== undefined && tableName.length > 0 ? `${tableName}${keyLabel}` : keyLabel;
}

function isBatchRmItem(entry: BatchRmItem | TupleKey | OrderedTerm): entry is BatchRmItem {
  return !Array.isArray(entry) && !(entry instanceof OrderedTerm);
}

export class KeystoneClient {
  readonly cache: IsolateRouteCache;
  readonly colocationDepth: ColocationDepth | null;
  readonly tableName: string | undefined;
  private readonly rootShardId: ShardId;
  private readonly getShard: (shardId: ShardId) => KeystoneShardClientStub;
  private readonly router: KeystoneRouterClientStub | undefined;
  private readonly defaultScanLimit: number;
  private readonly maxHops: number;
  private readonly maxRetries: number;
  private readonly routerRefreshAfterMoves: number;
  private readonly onRetryDelay: (attempt: number) => Promise<void>;

  constructor(options: KeystoneClientOptions) {
    this.cache = options.cache ?? new IsolateRouteCache(options.rootShardId);
    this.colocationDepth = ColocationDepth.parseNullable(options.colocationDepth);
    this.tableName = options.tableName;
    this.rootShardId = options.rootShardId;
    this.getShard = options.getShard;
    this.router = options.router;
    this.defaultScanLimit = options.defaultScanLimit ?? DEFAULT_CLIENT_CONFIG.defaultScanLimit;
    this.maxHops = options.maxHops ?? DEFAULT_CLIENT_CONFIG.maxHops;
    this.maxRetries = options.maxRetries ?? DEFAULT_CLIENT_CONFIG.maxRetries;
    this.routerRefreshAfterMoves =
      options.routerRefreshAfterMoves ?? DEFAULT_CLIENT_CONFIG.routerRefreshAfterMoves;
    this.onRetryDelay = options.onRetryDelay ?? createBackoffDelay(options.backoff);
  }

  async warmFromRouter(): Promise<void> {
    if (this.router === undefined || this.cache.isWarmed()) return;
    try {
      await this.refreshFromRouter();
    } catch {
      // Router is best-effort; root shard + MOVED responses heal cold isolate caches.
    }
  }

  // Coalesce concurrent snapshot refreshes on the shared IsolateRouteCache so concurrent
  // requests on a cold or stale isolate do not thundering-herd the Router DO.
  async refreshFromRouter(): Promise<boolean> {
    const router = this.router;
    if (router === undefined) return false;
    return this.cache.refresh(async () => {
      const routes = await router.snapshot();
      return routes.map(fromWireRouteEntry);
    });
  }

  private async nextShardAfterMoved(
    fromShardId: ShardId,
    target: OrderedTerm | Cursor,
    splitKey: OrderedTerm,
    rightShardId: ShardId,
    movedCount: number,
    alreadyRefreshed: boolean,
  ): Promise<{ readonly shardId: ShardId; readonly refreshed: boolean }> {
    this.cache.learnRedirect(fromShardId, splitKey, rightShardId);
    if (
      !alreadyRefreshed &&
      this.router !== undefined &&
      movedCount >= this.routerRefreshAfterMoves
    ) {
      try {
        await this.refreshFromRouter();
        return { shardId: this.cache.lookup(target).shardId, refreshed: true };
      } catch {
        // Router is a best-effort accelerator; fall back to B-link sibling chasing.
        return { shardId: rightShardId, refreshed: true };
      }
    }
    return { shardId: rightShardId, refreshed: alreadyRefreshed };
  }

  private async nextShardAfterMovedDesc(
    fromShardId: ShardId,
    endBound: Cursor | null,
    splitKey: OrderedTerm,
    rightShardId: ShardId,
    movedCount: number,
    alreadyRefreshed: boolean,
  ): Promise<{ readonly shardId: ShardId; readonly refreshed: boolean }> {
    this.cache.learnRedirect(fromShardId, splitKey, rightShardId);
    if (
      !alreadyRefreshed &&
      this.router !== undefined &&
      movedCount >= this.routerRefreshAfterMoves
    ) {
      try {
        await this.refreshFromRouter();
        return { shardId: this.cache.lookupBefore(endBound).shardId, refreshed: true };
      } catch {
        // Router is a best-effort accelerator; fall back to B-link sibling chasing.
        return { shardId: rightShardId, refreshed: true };
      }
    }
    return { shardId: rightShardId, refreshed: alreadyRefreshed };
  }

  async put(
    key: TupleKey | OrderedTerm,
    value: JsonValue,
    options?: PutOptions,
  ): Promise<PutResult> {
    if (options?.ifAbsent === true && options.expected !== undefined) {
      throw new RangeError("put() options cannot specify both ifAbsent and expected");
    }
    if (options?.ifAbsent === true && options.expectedVersion !== undefined) {
      throw new RangeError("put() options cannot specify both ifAbsent and expectedVersion");
    }
    const parsedExpectedVersion =
      options?.expectedVersion !== undefined
        ? LamportVersion.parse(options.expectedVersion)
        : undefined;
    if (options?.ttlMs !== undefined && options.expiresAtMs !== undefined) {
      throw new RangeError("put() options cannot specify both ttlMs and expiresAtMs");
    }
    let resolvedExpiresAtMs: number | null = null;
    if (options?.ttlMs !== undefined) {
      if (!Number.isFinite(options.ttlMs) || options.ttlMs <= 0) {
        throw new RangeError(`put() ttlMs must be a positive finite number, got ${options.ttlMs}`);
      }
      resolvedExpiresAtMs = Math.ceil(Date.now() + options.ttlMs);
    } else if (options?.expiresAtMs !== undefined) {
      if (!Number.isFinite(options.expiresAtMs) || options.expiresAtMs <= 0) {
        throw new RangeError(
          `put() expiresAtMs must be a positive finite timestamp, got ${options.expiresAtMs}`,
        );
      }
      resolvedExpiresAtMs = Math.floor(options.expiresAtMs);
    }

    await this.warmFromRouter();
    const term = OrderedTerm.from(key);
    if (this.colocationDepth !== null && term.prefixOfDepth(this.colocationDepth) === null) {
      throw new KeystoneColocationError(
        `put() key must have at least ${this.colocationDepth} tuple elements (colocationDepth=${this.colocationDepth})`,
      );
    }
    const valCtx = formatKeyContext(this.tableName, term);
    const encodedValue = EncodedValue.encode(value, valCtx);
    const expectedBytes =
      options?.ifAbsent === true
        ? null
        : options?.expected !== undefined
          ? EncodedValue.encode(options.expected, valCtx).toBytes()
          : undefined;
    const keyBytes = term.toBytes();
    const valueBytes = encodedValue.toBytes();

    let shardId = this.cache.lookup(term).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      let wireResult: WirePutResult;
      try {
        wireResult = await this.getShard(shardId).put(
          keyBytes,
          valueBytes,
          expectedBytes,
          Date.now(),
          options?.recordOutbox,
          resolvedExpiresAtMs,
          parsedExpectedVersion,
        );
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "put",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(term).shardId;
        continue;
      }

      const result = fromWirePutResult(wireResult);
      if (result.ok) {
        return {
          swapped: result.swapped,
          value: result.value !== null ? result.value.decode() : undefined,
          previous: result.previous !== null ? result.previous.decode() : undefined,
          ...(result.version !== undefined ? { version: result.version } : {}),
          ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
        };
      }
      if (result.code === "MOVED") {
        hops += 1;
        movedCount += 1;
        const next = await this.nextShardAfterMoved(
          shardId,
          term,
          result.splitKey,
          result.rightShardId,
          movedCount,
          refreshed,
        );
        shardId = next.shardId;
        refreshed = next.refreshed;
        continue;
      }
      retries += 1;
      if (retries > this.maxRetries) {
        if (result.code === "OVERLOADED") {
          throw new KeystoneOverloadedError("put", result.reason, result.retryAfterMs);
        }
        throw new KeystoneRetriesExceededError("put", this.maxRetries);
      }
      await this.onRetryDelay(retries);
      shardId = this.cache.lookup(term).shardId;
    }

    throw new KeystoneMaxHopsExceededError("put", this.maxHops);
  }

  // Coalesced multi-key put: groups entries by destination shard using the route cache,
  // sends one batchPut RPC per shard in parallel (1 SQLite tx / 1 SRS commit per shard),
  // and transparently retries any MOVED / RETRY / OVERLOADED entries via put().
  async batchPut(items: readonly BatchPutItem[]): Promise<readonly PutResult[]> {
    if (items.length === 0) return [];
    await this.warmFromRouter();

    const prepared = items.map((item) => {
      const opts = item.options;
      if (opts?.ifAbsent === true && opts.expected !== undefined) {
        throw new RangeError("batchPut() options cannot specify both ifAbsent and expected");
      }
      if (opts?.ifAbsent === true && opts.expectedVersion !== undefined) {
        throw new RangeError("batchPut() options cannot specify both ifAbsent and expectedVersion");
      }
      const parsedExpectedVersion =
        opts?.expectedVersion !== undefined
          ? LamportVersion.parse(opts.expectedVersion)
          : undefined;
      if (opts?.ttlMs !== undefined && opts.expiresAtMs !== undefined) {
        throw new RangeError("batchPut() options cannot specify both ttlMs and expiresAtMs");
      }
      let resolvedExpiresAtMs: number | null = null;
      if (opts?.ttlMs !== undefined) {
        if (!Number.isFinite(opts.ttlMs) || opts.ttlMs <= 0) {
          throw new RangeError(
            `batchPut() ttlMs must be a positive finite number, got ${opts.ttlMs}`,
          );
        }
        resolvedExpiresAtMs = Math.ceil(Date.now() + opts.ttlMs);
      } else if (opts?.expiresAtMs !== undefined) {
        if (!Number.isFinite(opts.expiresAtMs) || opts.expiresAtMs <= 0) {
          throw new RangeError(
            `batchPut() expiresAtMs must be a positive finite timestamp, got ${opts.expiresAtMs}`,
          );
        }
        resolvedExpiresAtMs = Math.floor(opts.expiresAtMs);
      }
      const term = OrderedTerm.from(item.key);
      if (this.colocationDepth !== null && term.prefixOfDepth(this.colocationDepth) === null) {
        throw new KeystoneColocationError(
          `batchPut() key must have at least ${this.colocationDepth} tuple elements (colocationDepth=${this.colocationDepth})`,
        );
      }
      const expectedBytes =
        opts?.ifAbsent === true
          ? null
          : opts?.expected !== undefined
            ? EncodedValue.encode(opts.expected, formatKeyContext(this.tableName, term)).toBytes()
            : undefined;
      const retryOptions: PutOptions | undefined =
        opts === undefined
          ? undefined
          : {
              ...(opts.ifAbsent === true ? { ifAbsent: true as const } : {}),
              ...(opts.expected !== undefined ? { expected: opts.expected } : {}),
              ...(parsedExpectedVersion !== undefined
                ? { expectedVersion: parsedExpectedVersion }
                : {}),
              ...(opts.recordOutbox !== undefined ? { recordOutbox: opts.recordOutbox } : {}),
              ...(resolvedExpiresAtMs !== null ? { expiresAtMs: resolvedExpiresAtMs } : {}),
            };
      return {
        item,
        term,
        retryOptions,
        wire: {
          key: term.toBytes(),
          value: EncodedValue.encode(item.value, formatKeyContext(this.tableName, term)).toBytes(),
          ...(expectedBytes !== undefined ? { expected: expectedBytes } : {}),
          ...(parsedExpectedVersion !== undefined
            ? { expectedVersion: parsedExpectedVersion }
            : {}),
          ...(opts?.recordOutbox !== undefined ? { recordOutbox: opts.recordOutbox } : {}),
          ...(resolvedExpiresAtMs !== null ? { expiresAtMs: resolvedExpiresAtMs } : {}),
        } satisfies WireBatchPutEntry,
      };
    });

    // Partition by cached destination shard preserving original indices.
    const byShard = new Map<ShardId, number[]>();
    for (let i = 0; i < prepared.length; i += 1) {
      const entry = prepared[i];
      if (entry === undefined) continue;
      const shardId = this.cache.lookup(entry.term).shardId;
      let bucket = byShard.get(shardId);
      if (bucket === undefined) {
        bucket = [];
        byShard.set(shardId, bucket);
      }
      bucket.push(i);
    }

    const results: Array<PutResult | undefined> = Array.from(
      { length: prepared.length },
      () => undefined,
    );
    const retryIndices: number[] = [];

    await Promise.all(
      [...byShard.entries()].map(async ([shardId, indices]) => {
        const stub = this.getShard(shardId);
        if (typeof stub.batchPut !== "function") {
          for (const idx of indices) {
            retryIndices.push(idx);
          }
          return;
        }
        const wireBatch: WireBatchPutEntry[] = [];
        for (const idx of indices) {
          const entry = prepared[idx];
          if (entry !== undefined) {
            wireBatch.push(entry.wire);
          }
        }
        let wireResults: readonly WirePutResult[];
        try {
          wireResults = await stub.batchPut(wireBatch, Date.now());
        } catch (err) {
          if (!turnedAwayByRuntime(err)) throw err;
          for (const idx of indices) {
            retryIndices.push(idx);
          }
          return;
        }
        for (let j = 0; j < indices.length; j += 1) {
          const origIdx = indices[j];
          const wireRes = wireResults[j];
          if (origIdx === undefined || wireRes === undefined) continue;
          const decoded = fromWirePutResult(wireRes);
          if (decoded.ok) {
            results[origIdx] = {
              swapped: decoded.swapped,
              value: decoded.value !== null ? decoded.value.decode() : undefined,
              previous: decoded.previous !== null ? decoded.previous.decode() : undefined,
              ...(decoded.version !== undefined ? { version: decoded.version } : {}),
              ...(decoded.expiresAtMs !== undefined ? { expiresAtMs: decoded.expiresAtMs } : {}),
            };
          } else {
            if (decoded.code === "MOVED") {
              this.cache.learnRedirect(shardId, decoded.splitKey, decoded.rightShardId);
            }
            retryIndices.push(origIdx);
          }
        }
      }),
    );

    if (retryIndices.length > 0) {
      // Group retries by canonical key so duplicate keys in the same batch execute strictly
      // in original batch order while distinct keys still retry concurrently.
      retryIndices.sort((a, b) => a - b);
      const retriesByKey = new Map<string, number[]>();
      for (const idx of retryIndices) {
        const entry = prepared[idx];
        if (entry === undefined) continue;
        const keyHex = entry.term.toHex();
        let group = retriesByKey.get(keyHex);
        if (group === undefined) {
          group = [];
          retriesByKey.set(keyHex, group);
        }
        group.push(idx);
      }
      await Promise.all(
        [...retriesByKey.values()].map(async (group) => {
          for (const idx of group) {
            const entry = prepared[idx];
            if (entry === undefined) continue;
            // Use pre-resolved expiresAtMs (never re-evaluating ttlMs) so retries cannot extend leases.
            results[idx] = await this.put(entry.item.key, entry.item.value, entry.retryOptions);
          }
        }),
      );
    }

    const resolved: PutResult[] = [];
    for (const r of results) {
      if (r === undefined) {
        throw new Error("batchPut() invariant violation: missing item result");
      }
      resolved.push(r);
    }
    return resolved;
  }

  async get(key: TupleKey | OrderedTerm): Promise<GetResult> {
    await this.warmFromRouter();
    const term = OrderedTerm.from(key);
    const keyBytes = term.toBytes();
    let shardId = this.cache.lookup(term).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      let wireResult: WireGetResult;
      try {
        wireResult = await this.getShard(shardId).get(keyBytes, Date.now());
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "get",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(term).shardId;
        continue;
      }

      const result = fromWireGetResult(wireResult);
      if (result.ok) {
        if (result.found) {
          return {
            found: true,
            value: result.value.decode(),
            version: result.version,
            ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
          };
        }
        return { found: false, value: undefined };
      }
      if (result.code === "MOVED") {
        hops += 1;
        movedCount += 1;
        const next = await this.nextShardAfterMoved(
          shardId,
          term,
          result.splitKey,
          result.rightShardId,
          movedCount,
          refreshed,
        );
        shardId = next.shardId;
        refreshed = next.refreshed;
        continue;
      }
      retries += 1;
      if (retries > this.maxRetries) {
        if (result.code === "OVERLOADED") {
          throw new KeystoneOverloadedError("get", result.reason, result.retryAfterMs);
        }
        throw new KeystoneRetriesExceededError("get", this.maxRetries);
      }
      await this.onRetryDelay(retries);
      shardId = this.cache.lookup(term).shardId;
    }

    throw new KeystoneMaxHopsExceededError("get", this.maxHops);
  }

  async tx(request: TxRequest): Promise<TxResult> {
    const depth = this.colocationDepth;
    if (depth === null) {
      throw new KeystoneColocationError(
        "tx() requires a client/table opened with colocationDepth >= 1",
      );
    }
    const checks = request.checks ?? [];
    const ops = request.ops;
    if (checks.length > DEFAULT_MAX_TX_CHECKS) {
      throw new KeystoneColocationError(
        `tx() exceeded max checks (${checks.length} > ${DEFAULT_MAX_TX_CHECKS})`,
      );
    }
    if (ops.length > DEFAULT_MAX_TX_OPS) {
      throw new KeystoneColocationError(
        `tx() exceeded max ops (${ops.length} > ${DEFAULT_MAX_TX_OPS})`,
      );
    }

    let groupTerm: OrderedTerm | null =
      request.group !== undefined ? OrderedTerm.from(request.group) : null;
    if (groupTerm !== null) {
      const canonical = groupTerm.prefixOfDepth(depth);
      if (canonical === null || !canonical.equals(groupTerm)) {
        throw new KeystoneColocationError(
          `tx() group must have exact tuple length ${depth} (colocationDepth=${depth})`,
        );
      }
    }

    const wireChecks: WireTxCheck[] = [];
    for (const check of checks) {
      const term = OrderedTerm.from(check.key);
      const keyGroup = term.prefixOfDepth(depth);
      if (keyGroup === null) {
        throw new KeystoneColocationError(
          `tx() check key must have at least ${depth} tuple elements (colocationDepth=${depth})`,
        );
      }
      if (groupTerm === null) {
        groupTerm = keyGroup;
      } else if (!keyGroup.equals(groupTerm)) {
        throw new KeystoneColocationError(
          `tx() check key does not belong to colocation group of depth ${depth}`,
        );
      }
      const hasIfAbsent = "ifAbsent" in check && check.ifAbsent === true;
      const hasIfExists = "ifExists" in check && check.ifExists === true;
      const hasExpected = "expected" in check && check.expected !== undefined;
      const hasExpectedVersion = "expectedVersion" in check && check.expectedVersion !== undefined;
      const predicateCount =
        (hasIfAbsent ? 1 : 0) +
        (hasIfExists ? 1 : 0) +
        (hasExpected ? 1 : 0) +
        (hasExpectedVersion ? 1 : 0);
      if (predicateCount !== 1) {
        throw new RangeError(
          "tx() check must specify exactly one of ifAbsent, ifExists, expected, or expectedVersion",
        );
      }
      if (hasIfAbsent) {
        wireChecks.push({ kind: "ifAbsent", key: term.toBytes() });
      } else if (hasIfExists) {
        wireChecks.push({ kind: "ifExists", key: term.toBytes() });
      } else if ("expected" in check && hasExpected) {
        wireChecks.push({
          kind: "expected",
          key: term.toBytes(),
          expected: EncodedValue.encode(check.expected).toBytes(),
        });
      } else if ("expectedVersion" in check && hasExpectedVersion) {
        wireChecks.push({
          kind: "expectedVersion",
          key: term.toBytes(),
          expectedVersion: LamportVersion.parse(check.expectedVersion),
        });
      }
    }

    // Resolve all ttlMs -> expiresAtMs ONCE before retries so split/overload retries never extend leases.
    const nowAtIssue = Date.now();
    const wireOps: WireTxOp[] = [];
    for (const op of ops) {
      const term = OrderedTerm.from(op.key);
      const keyGroup = term.prefixOfDepth(depth);
      if (keyGroup === null) {
        throw new KeystoneColocationError(
          `tx() op key must have at least ${depth} tuple elements (colocationDepth=${depth})`,
        );
      }
      if (groupTerm === null) {
        groupTerm = keyGroup;
      } else if (!keyGroup.equals(groupTerm)) {
        throw new KeystoneColocationError(
          `tx() op key does not belong to colocation group of depth ${depth}`,
        );
      }
      const opRecordOutbox = op.recordOutbox ?? request.recordOutbox;
      if (op.op === "put") {
        if (op.ttlMs !== undefined && op.expiresAtMs !== undefined) {
          throw new RangeError("tx() put op cannot specify both ttlMs and expiresAtMs");
        }
        let resolvedExpiresAtMs: number | null = null;
        if (op.ttlMs !== undefined) {
          if (!Number.isFinite(op.ttlMs) || op.ttlMs <= 0) {
            throw new RangeError(`tx() ttlMs must be a positive finite number, got ${op.ttlMs}`);
          }
          resolvedExpiresAtMs = Math.ceil(nowAtIssue + op.ttlMs);
        } else if (op.expiresAtMs !== undefined) {
          if (!Number.isFinite(op.expiresAtMs) || op.expiresAtMs <= 0) {
            throw new RangeError(
              `tx() expiresAtMs must be a positive finite timestamp, got ${op.expiresAtMs}`,
            );
          }
          resolvedExpiresAtMs = Math.floor(op.expiresAtMs);
        }
        wireOps.push({
          op: "put",
          key: term.toBytes(),
          value: EncodedValue.encode(op.value).toBytes(),
          ...(resolvedExpiresAtMs !== null ? { expiresAtMs: resolvedExpiresAtMs } : {}),
          ...(opRecordOutbox !== undefined ? { recordOutbox: opRecordOutbox } : {}),
        });
      } else {
        wireOps.push({
          op: "rm",
          key: term.toBytes(),
          ...(opRecordOutbox !== undefined ? { recordOutbox: opRecordOutbox } : {}),
        });
      }
    }

    if (groupTerm === null) {
      throw new KeystoneColocationError(
        "tx() requires either an explicit group or at least one check/op",
      );
    }

    await this.warmFromRouter();
    const groupBytes = groupTerm.toBytes();
    let shardId = this.cache.lookup(groupTerm).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      const stub = this.getShard(shardId);
      if (typeof stub.tx !== "function") {
        throw new KeystoneColocationError("Shard stub does not support colocated tx()");
      }
      let wireResult: WireTxResult;
      try {
        wireResult = await stub.tx(groupBytes, wireChecks, wireOps, Date.now());
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "tx",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(groupTerm).shardId;
        continue;
      }

      const result = fromWireTxResult(wireResult);
      if (result.ok) {
        if (result.committed) {
          return {
            committed: true,
            version: result.version,
            versions: result.versions,
          };
        }
        return {
          committed: false,
          conflict: {
            checkIndex: result.conflict.checkIndex,
            key: result.conflict.key.decode(),
            found: result.conflict.found,
            ...(result.conflict.found && result.conflict.value !== null
              ? { value: result.conflict.value.decode() }
              : {}),
            ...(result.conflict.version !== undefined ? { version: result.conflict.version } : {}),
            ...(result.conflict.expiresAtMs !== undefined
              ? { expiresAtMs: result.conflict.expiresAtMs }
              : {}),
          },
        };
      }
      if (result.code === "MOVED") {
        hops += 1;
        movedCount += 1;
        const next = await this.nextShardAfterMoved(
          shardId,
          groupTerm,
          result.splitKey,
          result.rightShardId,
          movedCount,
          refreshed,
        );
        shardId = next.shardId;
        refreshed = next.refreshed;
        continue;
      }
      retries += 1;
      if (retries > this.maxRetries) {
        if (result.code === "OVERLOADED") {
          throw new KeystoneOverloadedError("tx", result.reason, result.retryAfterMs);
        }
        throw new KeystoneRetriesExceededError("tx", this.maxRetries);
      }
      await this.onRetryDelay(retries);
      shardId = this.cache.lookup(groupTerm).shardId;
    }

    throw new KeystoneMaxHopsExceededError("tx", this.maxHops);
  }

  async rm(key: TupleKey | OrderedTerm, options?: RmOptions): Promise<RmResult> {
    if (options?.ifExists === true && options.expected !== undefined) {
      throw new RangeError("rm() options cannot specify both ifExists and expected");
    }
    if (options?.ifExists === true && options.expectedVersion !== undefined) {
      throw new RangeError("rm() options cannot specify both ifExists and expectedVersion");
    }
    const parsedExpectedVersion =
      options?.expectedVersion !== undefined
        ? LamportVersion.parse(options.expectedVersion)
        : undefined;
    await this.warmFromRouter();
    const term = OrderedTerm.from(key);
    if (this.colocationDepth !== null && term.prefixOfDepth(this.colocationDepth) === null) {
      throw new KeystoneColocationError(
        `rm() key must have at least ${this.colocationDepth} tuple elements (colocationDepth=${this.colocationDepth})`,
      );
    }
    const keyBytes = term.toBytes();
    const expectedBytes =
      options?.expected !== undefined ? EncodedValue.encode(options.expected).toBytes() : undefined;
    let shardId = this.cache.lookup(term).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      let wireResult: WireRmResult;
      try {
        wireResult = await this.getShard(shardId).rm(
          keyBytes,
          expectedBytes,
          Date.now(),
          options?.recordOutbox,
          parsedExpectedVersion,
        );
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "rm",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(term).shardId;
        continue;
      }

      const result = fromWireRmResult(wireResult);
      if (result.ok) {
        return {
          deleted: result.deleted,
          previous: result.previous !== null ? result.previous.decode() : undefined,
          ...(result.version !== undefined ? { version: result.version } : {}),
        };
      }
      if (result.code === "MOVED") {
        hops += 1;
        movedCount += 1;
        const next = await this.nextShardAfterMoved(
          shardId,
          term,
          result.splitKey,
          result.rightShardId,
          movedCount,
          refreshed,
        );
        shardId = next.shardId;
        refreshed = next.refreshed;
        continue;
      }
      retries += 1;
      if (retries > this.maxRetries) {
        if (result.code === "OVERLOADED") {
          throw new KeystoneOverloadedError("rm", result.reason, result.retryAfterMs);
        }
        throw new KeystoneRetriesExceededError("rm", this.maxRetries);
      }
      await this.onRetryDelay(retries);
      shardId = this.cache.lookup(term).shardId;
    }

    throw new KeystoneMaxHopsExceededError("rm", this.maxHops);
  }

  async subscribe(
    prefix: TupleKey | OrderedTerm,
    options: WatchOptions = {},
  ): Promise<KeystoneWatchStream> {
    const { prefix: prefixTerm, endBound } = resolvePrefixBounds(prefix);
    const openShardWatch = async (shardId: ShardId, query: ShardWatchQuery): Promise<WebSocket> => {
      const stub = this.getShard(shardId);
      if (stub.openWatch === undefined) {
        throw new Error("Shard stub does not support watch subscriptions (missing openWatch)");
      }
      return stub.openWatch(query);
    };

    const initialEntries =
      options.includeInitial === true
        ? async () => {
            const collected: Array<{
              readonly key: OrderedTerm;
              readonly value: JsonValue;
            }> = [];
            let page = await this.scan(prefixTerm);
            collected.push(...page.entries);
            while (page.cursor !== null) {
              page = await this.scan(page.cursor);
              collected.push(...page.entries);
            }
            return collected;
          }
        : undefined;

    return KeystoneWatchStream.open({
      prefix: prefixTerm,
      endBound,
      cache: this.cache,
      openShardWatch,
      warmRoutes: () => this.warmFromRouter(),
      ...(options.maxShards !== undefined ? { maxShards: options.maxShards } : {}),
      ...(initialEntries !== undefined ? { initialEntries } : {}),
      ...(options.signal !== undefined ? { signal: options.signal } : {}),
    });
  }

  async scan(
    target: TupleKey | OrderedTerm | ScanCursor,
    options: ScanOptions = {},
  ): Promise<ScanResult> {
    await this.warmFromRouter();
    const limit = options.limit ?? this.defaultScanLimit;
    if (!Number.isSafeInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }

    const isContinuation = target instanceof ScanCursor;
    let direction: ScanDirection;
    if (isContinuation) {
      if (options.direction !== undefined && options.direction !== target.direction) {
        throw new RangeError("ScanCursor direction does not match requested scan direction");
      }
      direction = target.direction;
    } else {
      direction = options.direction ?? "asc";
    }

    const range = isContinuation
      ? { start: target.start, end: target.end }
      : Cursor.prefixRange(target);
    let cursor = range.start;
    if (range.end !== null && cursor.gte(range.end)) {
      return { entries: [], cursor: null };
    }

    const traceScanId = options.traceScanId;
    if (direction === "desc") {
      return this.scanDesc(range.start, range.end, limit, isContinuation, traceScanId);
    }

    if (traceScanId !== undefined && !isContinuation) {
      KEYSTONE_TRACE.emit("keystone-shard", "scan_start", { scanId: traceScanId });
    }

    const startCursor = cursor;
    const endBoundBytes = range.end !== null ? range.end.toBytes() : null;
    const collected: ScanItem[] = [];
    let shardId = this.cache.lookup(cursor).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops && collected.length < limit) {
      const remaining = limit - collected.length;
      let wirePage: WireScanPageResult;
      try {
        wirePage = await this.getShard(shardId).scanPage(
          cursor.toBytes(),
          endBoundBytes,
          remaining,
          Date.now(),
          traceScanId,
          "asc",
        );
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "scan",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      const page = fromWireScanPageResult(wirePage);
      if (!page.ok) {
        if (page.code === "MOVED") {
          hops += 1;
          movedCount += 1;
          const next = await this.nextShardAfterMoved(
            shardId,
            cursor,
            page.splitKey,
            page.rightShardId,
            movedCount,
            refreshed,
          );
          shardId = next.shardId;
          refreshed = next.refreshed;
          continue;
        }
        retries += 1;
        if (retries > this.maxRetries) {
          if (page.code === "OVERLOADED") {
            const reason: OverloadReason = page.reason;
            throw new KeystoneOverloadedError("scan", reason, page.retryAfterMs);
          }
          throw new KeystoneRetriesExceededError("scan", this.maxRetries);
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      for (const entry of page.entries) {
        collected.push({
          key: entry.key,
          value: entry.value.decode(),
        });
      }

      if (page.nextCursor === null) {
        return { entries: collected, cursor: null };
      }

      if (page.nextShardId !== null && page.shardHi !== null) {
        hops += 1;
        movedCount = 0;
        this.cache.learn(page.shardHi, page.nextShardId);
        cursor = page.nextCursor;
        shardId = page.nextShardId;
        continue;
      }

      // Page filled `remaining` entries inside this shard.
      const lastCollected = collected.at(-1);
      const nextPos =
        lastCollected !== undefined ? lastCollected.key.strictlyAfter() : page.nextCursor;
      if (range.end !== null && nextPos.gte(range.end)) {
        return { entries: collected, cursor: null };
      }
      return {
        entries: collected,
        cursor: ScanCursor.create(nextPos, range.end),
      };
    }

    if (collected.length === 0 && cursor.equals(startCursor)) {
      throw new KeystoneMaxHopsExceededError("scan", this.maxHops);
    }

    if (range.end !== null && cursor.gte(range.end)) {
      return { entries: collected, cursor: null };
    }
    return { entries: collected, cursor: ScanCursor.create(cursor, range.end, "asc") };
  }

  // Split-safe descending keyset scan using Lehman-Yao right-chase:
  // starts from the largest cached splitKey < endBound, chases `right` on MOVED
  // until `cur.lo < endBound <= cur.hi`, and steps left by re-targeting `shard.lo`.
  private async scanDesc(
    startBound: Cursor,
    initialEnd: Cursor | null,
    limit: number,
    isContinuation: boolean,
    traceScanId: number | undefined,
  ): Promise<ScanResult> {
    const startBoundBytes = startBound.toBytes();
    let endBound: Cursor | null = initialEnd;
    const collected: ScanItem[] = [];
    let shardId = this.cache.lookupBefore(endBound).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    if (traceScanId !== undefined && !isContinuation) {
      KEYSTONE_TRACE.emit("keystone-shard", "desc_scan_start", { scanId: traceScanId, shardId });
    }

    while (hops < this.maxHops && collected.length < limit) {
      const remaining = limit - collected.length;
      let wirePage: WireScanPageResult;
      try {
        wirePage = await this.getShard(shardId).scanPage(
          startBoundBytes,
          endBound !== null ? endBound.toBytes() : null,
          remaining,
          Date.now(),
          traceScanId,
          "desc",
        );
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "scan",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookupBefore(endBound).shardId;
        continue;
      }

      const page = fromWireScanPageResult(wirePage);
      if (!page.ok) {
        if (page.code === "MOVED") {
          hops += 1;
          movedCount += 1;
          const next = await this.nextShardAfterMovedDesc(
            shardId,
            endBound,
            page.splitKey,
            page.rightShardId,
            movedCount,
            refreshed,
          );
          shardId = next.shardId;
          refreshed = next.refreshed;
          continue;
        }
        retries += 1;
        if (retries > this.maxRetries) {
          if (page.code === "OVERLOADED") {
            const reason: OverloadReason = page.reason;
            throw new KeystoneOverloadedError("scan", reason, page.retryAfterMs);
          }
          throw new KeystoneRetriesExceededError("scan", this.maxRetries);
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookupBefore(endBound).shardId;
        continue;
      }

      for (const entry of page.entries) {
        collected.push({
          key: entry.key,
          value: entry.value.decode(),
        });
      }

      if (page.nextCursor === null) {
        return { entries: collected, cursor: null };
      }

      if (collected.length >= limit) {
        const lastCollected = collected.at(-1);
        const nextEnd =
          lastCollected !== undefined ? Cursor.at(lastCollected.key) : page.nextCursor;
        if (nextEnd.lte(startBound)) {
          return { entries: collected, cursor: null };
        }
        return {
          entries: collected,
          cursor: ScanCursor.create(startBound, nextEnd, "desc"),
        };
      }

      // Shard exhausted with shard.lo > startBound: step left by re-targeting `< shard.lo`
      // and right-chasing if the cached predecessor split concurrently.
      endBound = page.nextCursor;
      if (endBound.lte(startBound)) {
        return { entries: collected, cursor: null };
      }
      hops += 1;
      movedCount = 0;
      const nextShardId = this.cache.lookupBefore(endBound).shardId;
      if (traceScanId !== undefined) {
        KEYSTONE_TRACE.emit("keystone-shard", "desc_scan_step_left", {
          scanId: traceScanId,
          fromShardId: shardId,
          toShardId: nextShardId,
        });
      }
      shardId = nextShardId;
    }

    const sameEnd =
      (endBound === null && initialEnd === null) ||
      (endBound !== null && initialEnd !== null && endBound.equals(initialEnd));
    if (collected.length === 0 && sameEnd) {
      throw new KeystoneMaxHopsExceededError("scan", this.maxHops);
    }
    return {
      entries: collected,
      cursor: ScanCursor.create(startBound, endBound, "desc"),
    };
  }

  // Exact prefix count over [start, end) across 1 or N shards using split-safe B-link traversal.
  // On a 1-shard table this executes in 1 DO RPC (SQLite PK range COUNT(*)).
  async count(prefix: TupleKey, options: CountOptions = {}): Promise<CountResult> {
    await this.warmFromRouter();
    const range = Cursor.prefixRange(prefix);
    let cursor = range.start;
    const endBoundBytes = range.end !== null ? range.end.toBytes() : null;
    const traceCountId = options.traceCountId;
    if (traceCountId !== undefined) {
      KEYSTONE_TRACE.emit("keystone-shard", "count_start", {
        countId: traceCountId,
        start: cursor.toBytes(),
        end: endBoundBytes,
      });
    }

    let total = 0;
    let shardId = this.cache.lookup(cursor).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      const stub = this.getShard(shardId);
      if (stub.countRange === undefined) {
        throw new Error("KeystoneShardClientStub.countRange is not implemented");
      }

      let wirePage: WireCountRangeResult;
      try {
        wirePage = await stub.countRange(cursor.toBytes(), endBoundBytes, Date.now(), traceCountId);
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "count",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      const page = fromWireCountRangeResult(wirePage);
      if (!page.ok) {
        if (page.code === "MOVED") {
          hops += 1;
          movedCount += 1;
          const next = await this.nextShardAfterMoved(
            shardId,
            cursor,
            page.splitKey,
            page.rightShardId,
            movedCount,
            refreshed,
          );
          shardId = next.shardId;
          refreshed = next.refreshed;
          continue;
        }
        retries += 1;
        if (retries > this.maxRetries) {
          if (page.code === "OVERLOADED") {
            const reason: OverloadReason = page.reason;
            throw new KeystoneOverloadedError("count", reason, page.retryAfterMs);
          }
          throw new KeystoneRetriesExceededError("count", this.maxRetries);
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      total += page.count;
      if (page.nextCursor === null) {
        return { count: total };
      }

      if (page.nextShardId !== null && page.shardHi !== null) {
        // Legitimate forward shard advance (strictly increasing cursor) must not burn maxHops,
        // which guards MOVED routing loops — otherwise count() would fail on tables with >64 shards.
        if (!page.nextCursor.gt(cursor)) {
          hops += 1;
        }
        movedCount = 0;
        this.cache.learn(page.shardHi, page.nextShardId);
        cursor = page.nextCursor;
        shardId = page.nextShardId;
        continue;
      }

      return { count: total };
    }

    throw new KeystoneMaxHopsExceededError("count", this.maxHops);
  }

  // Coalesced multi-key point read: groups keys by destination shard (1 RPC/shard in parallel),
  // preserving exact input order and transparently chasing any MOVED / OVERLOADED keys via get().
  async batchGet(keys: readonly (TupleKey | OrderedTerm)[]): Promise<readonly GetResult[]> {
    if (keys.length === 0) return [];
    await this.warmFromRouter();

    const terms = keys.map((k) => OrderedTerm.from(k));
    const byShard = new Map<ShardId, number[]>();
    for (let i = 0; i < terms.length; i += 1) {
      const term = terms[i];
      if (term === undefined) continue;
      const shardId = this.cache.lookup(term).shardId;
      let bucket = byShard.get(shardId);
      if (bucket === undefined) {
        bucket = [];
        byShard.set(shardId, bucket);
      }
      bucket.push(i);
    }

    const results: Array<GetResult | undefined> = Array.from(
      { length: terms.length },
      () => undefined,
    );
    const retryIndices: number[] = [];

    await Promise.all(
      Array.from(byShard.entries()).map(async ([shardId, indices]) => {
        const stub = this.getShard(shardId);
        if (typeof stub.batchGet !== "function") {
          for (const idx of indices) retryIndices.push(idx);
          return;
        }
        const wireKeys: Uint8Array[] = [];
        for (const idx of indices) {
          const term = terms[idx];
          if (term !== undefined) wireKeys.push(term.toBytes());
        }
        let wireResults: readonly WireGetResult[];
        try {
          wireResults = await stub.batchGet(wireKeys, Date.now());
        } catch (err) {
          if (!turnedAwayByRuntime(err)) throw err;
          for (const idx of indices) retryIndices.push(idx);
          return;
        }
        for (let j = 0; j < indices.length; j += 1) {
          const origIdx = indices[j];
          const wireRes = wireResults[j];
          if (origIdx === undefined || wireRes === undefined) continue;
          const decoded = fromWireGetResult(wireRes);
          if (decoded.ok) {
            if (!decoded.found) {
              results[origIdx] = { found: false, value: undefined };
            } else {
              results[origIdx] = {
                found: true,
                value: decoded.value.decode(),
                version: decoded.version,
                ...(decoded.expiresAtMs !== undefined ? { expiresAtMs: decoded.expiresAtMs } : {}),
              };
            }
          } else {
            if (decoded.code === "MOVED") {
              this.cache.learnRedirect(shardId, decoded.splitKey, decoded.rightShardId);
            }
            retryIndices.push(origIdx);
          }
        }
      }),
    );

    if (retryIndices.length > 0) {
      await Promise.all(
        retryIndices.map(async (idx) => {
          const term = terms[idx];
          if (term === undefined) return;
          results[idx] = await this.get(term);
        }),
      );
    }

    return results.map((res, idx) => {
      if (res === undefined) {
        throw new Error(`batchGet() missing result at index ${idx}`);
      }
      return res;
    });
  }

  // Coalesced multi-key delete: accepts bare TupleKey / OrderedTerm OR { key, options } items,
  // sends one batchRm RPC per shard (1 SQLite tx/shard), and retries MOVED/RETRY/OVERLOADED items
  // while serializing duplicate keys in original input order.
  async batchRm(
    items: readonly (BatchRmItem | TupleKey | OrderedTerm)[],
  ): Promise<readonly RmResult[]> {
    if (items.length === 0) return [];
    await this.warmFromRouter();

    const prepared = items.map((raw) => {
      const key = isBatchRmItem(raw) ? raw.key : raw;
      const opts = isBatchRmItem(raw) ? raw.options : undefined;
      if (opts?.ifExists === true && opts.expected !== undefined) {
        throw new RangeError("batchRm() options cannot specify both ifExists and expected");
      }
      if (opts?.ifExists === true && opts.expectedVersion !== undefined) {
        throw new RangeError("batchRm() options cannot specify both ifExists and expectedVersion");
      }
      const parsedExpectedVersion =
        opts?.expectedVersion !== undefined
          ? LamportVersion.parse(opts.expectedVersion)
          : undefined;
      const term = OrderedTerm.from(key);
      const expectedBytes =
        opts?.expected !== undefined
          ? EncodedValue.encode(opts.expected, formatKeyContext(this.tableName, term)).toBytes()
          : undefined;
      return {
        key,
        opts,
        term,
        wire: {
          key: term.toBytes(),
          ...(opts?.ifExists === true ? { ifExists: true } : {}),
          ...(expectedBytes !== undefined ? { expected: expectedBytes } : {}),
          ...(parsedExpectedVersion !== undefined
            ? { expectedVersion: parsedExpectedVersion }
            : {}),
          ...(opts?.recordOutbox !== undefined ? { recordOutbox: opts.recordOutbox } : {}),
        } satisfies WireBatchRmEntry,
      };
    });

    const byShard = new Map<ShardId, number[]>();
    for (let i = 0; i < prepared.length; i += 1) {
      const entry = prepared[i];
      if (entry === undefined) continue;
      const shardId = this.cache.lookup(entry.term).shardId;
      let bucket = byShard.get(shardId);
      if (bucket === undefined) {
        bucket = [];
        byShard.set(shardId, bucket);
      }
      bucket.push(i);
    }

    const results: Array<RmResult | undefined> = Array.from(
      { length: prepared.length },
      () => undefined,
    );
    const retryIndices: number[] = [];

    await Promise.all(
      Array.from(byShard.entries()).map(async ([shardId, indices]) => {
        const stub = this.getShard(shardId);
        if (typeof stub.batchRm !== "function") {
          for (const idx of indices) retryIndices.push(idx);
          return;
        }
        const wireBatch: WireBatchRmEntry[] = [];
        for (const idx of indices) {
          const entry = prepared[idx];
          if (entry !== undefined) wireBatch.push(entry.wire);
        }
        let wireResults: readonly WireRmResult[];
        try {
          wireResults = await stub.batchRm(wireBatch, Date.now());
        } catch (err) {
          if (!turnedAwayByRuntime(err)) throw err;
          for (const idx of indices) retryIndices.push(idx);
          return;
        }
        for (let j = 0; j < indices.length; j += 1) {
          const origIdx = indices[j];
          const wireRes = wireResults[j];
          if (origIdx === undefined || wireRes === undefined) continue;
          const decoded = fromWireRmResult(wireRes);
          if (decoded.ok) {
            results[origIdx] = {
              deleted: decoded.deleted,
              previous: decoded.previous !== null ? decoded.previous.decode() : undefined,
              ...(decoded.version !== undefined ? { version: decoded.version } : {}),
            };
          } else {
            if (decoded.code === "MOVED") {
              this.cache.learnRedirect(shardId, decoded.splitKey, decoded.rightShardId);
            }
            retryIndices.push(origIdx);
          }
        }
      }),
    );

    if (retryIndices.length > 0) {
      retryIndices.sort((a, b) => a - b);
      const retriesByKey = new Map<string, number[]>();
      for (const idx of retryIndices) {
        const entry = prepared[idx];
        if (entry === undefined) continue;
        const keyHex = entry.term.toHex();
        let group = retriesByKey.get(keyHex);
        if (group === undefined) {
          group = [];
          retriesByKey.set(keyHex, group);
        }
        group.push(idx);
      }
      await Promise.all(
        Array.from(retriesByKey.values()).map(async (group) => {
          for (const idx of group) {
            const entry = prepared[idx];
            if (entry === undefined) continue;
            results[idx] = await this.rm(entry.key, entry.opts);
          }
        }),
      );
    }

    return results.map((res, idx) => {
      if (res === undefined) {
        throw new Error(`batchRm() missing result at index ${idx}`);
      }
      return res;
    });
  }

  // Split-safe bulk prefix delete across 1 or N shards.
  // When `options.limit` is omitted, deletes all keys matching `prefix` in bounded shard chunks.
  async rmRange(
    prefix: TupleKey | OrderedTerm,
    options: RmRangeOptions = {},
  ): Promise<RmRangeResult> {
    if (
      options.limit !== undefined &&
      (!Number.isSafeInteger(options.limit) || options.limit <= 0)
    ) {
      throw new KeystoneInvalidScanLimitError(options.limit);
    }
    await this.warmFromRouter();
    const range = Cursor.prefixRange(prefix);
    let cursor = range.start;
    const endBoundBytes = range.end !== null ? range.end.toBytes() : null;
    const maxDelete = options.limit ?? Number.POSITIVE_INFINITY;

    let deletedTotal = 0;
    let shardId = this.cache.lookup(cursor).shardId;
    let hops = 0;
    let retries = 0;
    let movedCount = 0;
    let refreshed = false;

    while (hops < this.maxHops) {
      const remaining = maxDelete - deletedTotal;
      if (remaining <= 0) {
        return { deleted: deletedTotal, hasMore: true };
      }
      const chunkLimit = Math.min(DEFAULT_RM_RANGE_CHUNK_SIZE, remaining);
      const stub = this.getShard(shardId);
      if (stub.rmRange === undefined) {
        throw new Error("KeystoneShardClientStub.rmRange is not implemented");
      }

      let wireRes: WireRmRangeResult;
      try {
        wireRes = await stub.rmRange(
          cursor.toBytes(),
          endBoundBytes,
          chunkLimit,
          Date.now(),
          options.recordOutbox,
        );
      } catch (err) {
        if (!turnedAwayByRuntime(err)) throw err;
        retries += 1;
        if (retries > this.maxRetries) {
          throw new KeystoneOverloadedError(
            "rmRange",
            "RUNTIME_OVERLOADED",
            RUNTIME_OVERLOAD_RETRY_AFTER_MS,
          );
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      const page = fromWireRmRangeResult(wireRes);
      if (!page.ok) {
        if (page.code === "MOVED") {
          hops += 1;
          movedCount += 1;
          const next = await this.nextShardAfterMoved(
            shardId,
            cursor,
            page.splitKey,
            page.rightShardId,
            movedCount,
            refreshed,
          );
          shardId = next.shardId;
          refreshed = next.refreshed;
          continue;
        }
        retries += 1;
        if (retries > this.maxRetries) {
          if (page.code === "OVERLOADED") {
            throw new KeystoneOverloadedError("rmRange", page.reason, page.retryAfterMs);
          }
          throw new KeystoneRetriesExceededError("rmRange", this.maxRetries);
        }
        await this.onRetryDelay(retries);
        shardId = this.cache.lookup(cursor).shardId;
        continue;
      }

      deletedTotal += page.deleted;
      retries = 0;
      if (page.nextCursor === null) {
        return { deleted: deletedTotal, hasMore: false };
      }
      if (deletedTotal >= maxDelete) {
        return { deleted: deletedTotal, hasMore: true };
      }
      if (page.nextShardId !== null && page.shardHi !== null) {
        if (!page.nextCursor.gt(cursor)) {
          hops += 1;
        }
        movedCount = 0;
        this.cache.learn(page.shardHi, page.nextShardId);
        cursor = page.nextCursor;
        shardId = page.nextShardId;
        continue;
      }
      // Same shard, more rows remaining in range!
      cursor = page.nextCursor;
    }

    throw new KeystoneMaxHopsExceededError("rmRange", this.maxHops);
  }

  // Drops every shard of the table (non-root shards first, then root, then resets router + cache).
  async dropTable(): Promise<DropTableResult> {
    await this.refreshFromRouter().catch(() => false);
    const knownShards = new Set<ShardId>();
    for (const route of this.cache.snapshot()) {
      knownShards.add(route.shardId);
    }
    knownShards.add(this.rootShardId);

    const dropOne = async (
      shardId: ShardId,
    ): Promise<{ deletedRows: number; rightShardId: ShardId | null }> => {
      const stub = this.getShard(shardId);
      if (stub.dropShard === undefined) {
        throw new Error("KeystoneShardClientStub.dropShard is not implemented");
      }
      for (let retries = 0; retries <= this.maxRetries; retries += 1) {
        let wireRes: WireDropShardResult;
        try {
          wireRes = await stub.dropShard();
        } catch (err) {
          if (!turnedAwayByRuntime(err) || retries >= this.maxRetries) throw err;
          await this.onRetryDelay(retries + 1);
          continue;
        }
        const res = fromWireDropShardResult(wireRes);
        if (res.ok) {
          return { deletedRows: res.deletedRows, rightShardId: res.rightShardId };
        }
        if (retries >= this.maxRetries) {
          throw new KeystoneRetriesExceededError("dropTable", this.maxRetries);
        }
        await this.onRetryDelay(retries + 1);
      }
      throw new KeystoneRetriesExceededError("dropTable", this.maxRetries);
    };

    const dropped = new Set<ShardId>();
    let deletedRows = 0;

    // Drop non-root shards first, chasing any rightShardId pointers discovered along the way.
    const queue = Array.from(knownShards).filter((id) => id !== this.rootShardId);
    while (queue.length > 0) {
      const shardId = queue.shift()!;
      if (dropped.has(shardId)) continue;
      const res = await dropOne(shardId);
      dropped.add(shardId);
      deletedRows += res.deletedRows;
      if (
        res.rightShardId !== null &&
        res.rightShardId !== this.rootShardId &&
        !dropped.has(res.rightShardId)
      ) {
        queue.push(res.rightShardId);
      }
    }

    // Now drop root shard (and chase any rightShardId not yet seen by router!).
    const rootRes = await dropOne(this.rootShardId);
    dropped.add(this.rootShardId);
    deletedRows += rootRes.deletedRows;
    let extraRight = rootRes.rightShardId;
    while (extraRight !== null && !dropped.has(extraRight)) {
      const res = await dropOne(extraRight);
      dropped.add(extraRight);
      deletedRows += res.deletedRows;
      extraRight = res.rightShardId;
    }

    if (this.router?.resetTable !== undefined) {
      await this.router.resetTable();
    }
    this.cache.evict();

    return { shardsDropped: dropped.size, deletedRows };
  }
}
