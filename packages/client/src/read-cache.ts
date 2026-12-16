// Hot-key read-through cache for KEYSTONE tables (`caches.default` + bounded L1 LRU + SWR).
//
// Enforces the three invariants proved in `spec/keystone-read-cache.spock`:
//   1. Only found rows passing `shouldCache(value)` are cached; misses (`found: false`)
//      and uncacheable rows are never written to L1 or L2.
//   2. `put` and `rm` evict local L1 and L2 entries immediately (same-colo RYW/RYD),
//      and a per-key write generation prevents concurrent reads or SWR refreshes from
//      resurrecting pre-write values.
//   3. Remote colos observe bounded staleness strictly below `ttlMs`.

import {
  decodeJsonValue,
  KEYSTONE_TRACE,
  encodeJsonValue,
  LamportVersion,
  OrderedTerm,
  type JsonObject,
  type JsonValue,
  type TupleKey,
} from "@keystonedb/shared";
import type {
  BatchPutItem,
  BatchRmItem,
  DropTableResult,
  GetResult,
  PutOptions,
  PutResult,
  RmOptions,
  RmRangeOptions,
  RmRangeResult,
  RmResult,
  TxRequest,
  TxResult,
} from "./client.js";

export const DEFAULT_READ_CACHE_TTL_MS = 5_000;
export const DEFAULT_L1_MAX_ENTRIES = 1_024;

const DEFAULT_CACHE_SCHEME = "https";
const DEFAULT_CACHE_HOST = "keystone-read-cache.internal";
const DEFAULT_KEY_PREFIX = "v1";
const DEFAULT_NAMESPACE = "default";

export interface ReadCacheEntry {
  readonly value: JsonValue;
  readonly version: LamportVersion;
  readonly storedAtMs: number;
  readonly expiresAtMs: number;
  readonly keyExpiresAtMs?: number;
}

export interface ReadCacheStore {
  get(cacheKey: string, nowMs: number): Promise<ReadCacheEntry | null> | ReadCacheEntry | null;
  set(cacheKey: string, entry: ReadCacheEntry, ttlMs: number): Promise<void> | void;
  delete(cacheKey: string): Promise<void> | void;
  clear?(): Promise<void> | void;
}

export interface MemoryReadCacheStoreOptions {
  readonly maxEntries?: number;
  readonly onEvict?: (cacheKey: string, reason: "lru" | "expired") => void;
}

// Bounded in-isolate L1 LRU cache backed by a Map in insertion (recency) order.
export class MemoryReadCacheStore implements ReadCacheStore {
  private readonly maxEntries: number;
  private readonly onEvict: ((cacheKey: string, reason: "lru" | "expired") => void) | undefined;
  private readonly entries = new Map<string, ReadCacheEntry>();

  constructor(options: number | MemoryReadCacheStoreOptions = DEFAULT_L1_MAX_ENTRIES) {
    const resolved = typeof options === "number" ? { maxEntries: options } : options;
    const maxEntries = resolved.maxEntries ?? DEFAULT_L1_MAX_ENTRIES;
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 0) {
      throw new RangeError(
        `MemoryReadCacheStore maxEntries must be a non-negative integer, got ${maxEntries}`,
      );
    }
    this.maxEntries = maxEntries;
    this.onEvict = resolved.onEvict;
  }

  get size(): number {
    return this.entries.size;
  }

  get capacity(): number {
    return this.maxEntries;
  }

  has(cacheKey: string): boolean {
    return this.entries.has(cacheKey);
  }

  clear(): void {
    this.entries.clear();
  }

  get(cacheKey: string, nowMs: number): ReadCacheEntry | null {
    const entry = this.entries.get(cacheKey);
    if (entry === undefined) return null;
    if (nowMs >= entry.expiresAtMs) {
      this.entries.delete(cacheKey);
      this.onEvict?.(cacheKey, "expired");
      return null;
    }
    // Promote accessed key to most-recently-used tail.
    this.entries.delete(cacheKey);
    this.entries.set(cacheKey, entry);
    return {
      value: structuredClone(entry.value),
      version: entry.version,
      storedAtMs: entry.storedAtMs,
      expiresAtMs: entry.expiresAtMs,
      ...(entry.keyExpiresAtMs !== undefined ? { keyExpiresAtMs: entry.keyExpiresAtMs } : {}),
    };
  }

  set(cacheKey: string, entry: ReadCacheEntry, _ttlMs: number): void {
    if (this.maxEntries === 0) return;
    if (this.entries.has(cacheKey)) {
      this.entries.delete(cacheKey);
    } else {
      while (this.entries.size >= this.maxEntries) {
        const oldest = this.entries.keys().next();
        if (oldest.done) break;
        this.entries.delete(oldest.value);
        this.onEvict?.(oldest.value, "lru");
      }
    }
    this.entries.set(cacheKey, {
      value: structuredClone(entry.value),
      version: entry.version,
      storedAtMs: entry.storedAtMs,
      expiresAtMs: entry.expiresAtMs,
      ...(entry.keyExpiresAtMs !== undefined ? { keyExpiresAtMs: entry.keyExpiresAtMs } : {}),
    });
  }

  delete(cacheKey: string): void {
    this.entries.delete(cacheKey);
  }
}

// Structural subset of Cloudflare Workers `Cache` (`caches.default`) needed by `WorkersCacheStore`.
export interface WorkersCacheLike {
  match(request: string): Promise<Response | undefined>;
  put(request: string, response: Response): Promise<void>;
  delete(request: string): Promise<boolean>;
}

export interface WorkersCacheStoreOptions {
  readonly cache?: WorkersCacheLike;
  readonly origin?: string;
  readonly keyPrefix?: string;
}

function isWorkersCacheLike(value: unknown): value is WorkersCacheLike {
  if (typeof value !== "object" || value === null) return false;
  return (
    "match" in value &&
    typeof value.match === "function" &&
    "put" in value &&
    typeof value.put === "function" &&
    "delete" in value &&
    typeof value.delete === "function"
  );
}

function resolveDefaultWorkersCache(): WorkersCacheLike | undefined {
  if (!("caches" in globalThis)) return undefined;
  const cacheStorage: unknown = Reflect.get(globalThis, "caches");
  if (typeof cacheStorage !== "object" || cacheStorage === null || !("default" in cacheStorage)) {
    return undefined;
  }
  const defaultCache: unknown = Reflect.get(cacheStorage, "default");
  return isWorkersCacheLike(defaultCache) ? defaultCache : undefined;
}

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseEnvelope(decoded: JsonValue): ReadCacheEntry | null {
  if (!isJsonObject(decoded)) {
    return null;
  }
  const value = decoded["v"];
  const rawVersion = decoded["rv"];
  const storedAtMs = decoded["s"];
  const expiresAtMs = decoded["e"];
  const keyExpiresAtMs = decoded["ke"];
  if (
    value === undefined ||
    typeof storedAtMs !== "number" ||
    !Number.isFinite(storedAtMs) ||
    typeof expiresAtMs !== "number" ||
    !Number.isFinite(expiresAtMs) ||
    (rawVersion !== undefined &&
      (typeof rawVersion !== "number" || !Number.isSafeInteger(rawVersion) || rawVersion < 0)) ||
    (keyExpiresAtMs !== undefined &&
      (typeof keyExpiresAtMs !== "number" || !Number.isFinite(keyExpiresAtMs)))
  ) {
    return null;
  }
  return {
    value,
    version: rawVersion !== undefined ? LamportVersion.parse(rawVersion) : LamportVersion.ZERO,
    storedAtMs,
    expiresAtMs,
    ...(keyExpiresAtMs !== undefined ? { keyExpiresAtMs } : {}),
  };
}

function normalizeOrigin(origin: string | undefined): string {
  const raw = origin ?? `${DEFAULT_CACHE_SCHEME}://${DEFAULT_CACHE_HOST}`;
  const trimmed = raw.replace(/\/+$/, "");
  // Validate synthetic origin as a real URL so `caches.default` never rejects keys.
  const parsed = new URL(trimmed);
  return parsed.origin;
}

// Colo-local L2 read cache backed by Cloudflare Workers `caches.default` using
// synthetic HTTPS cache URLs and millisecond-accurate expiry envelopes.
export class WorkersCacheStore implements ReadCacheStore {
  private readonly cache: WorkersCacheLike;
  private readonly origin: string;
  private readonly keyPrefix: string;

  constructor(options: WorkersCacheStoreOptions = {}) {
    const resolvedCache = options.cache ?? resolveDefaultWorkersCache();
    if (resolvedCache === undefined) {
      throw new Error(
        "WorkersCacheStore requires a Workers Cache instance (caches.default is unavailable in this runtime)",
      );
    }
    this.cache = resolvedCache;
    this.origin = normalizeOrigin(options.origin);
    this.keyPrefix = encodeURIComponent(options.keyPrefix ?? DEFAULT_KEY_PREFIX);
  }

  urlForKey(cacheKey: string): string {
    return `${this.origin}/${this.keyPrefix}/${cacheKey}`;
  }

  async get(cacheKey: string, nowMs: number): Promise<ReadCacheEntry | null> {
    const url = this.urlForKey(cacheKey);
    const response = await this.cache.match(url);
    if (response === undefined || !response.ok) return null;

    let entry: ReadCacheEntry | null;
    try {
      const bytes = new Uint8Array(await response.arrayBuffer());
      entry = parseEnvelope(decodeJsonValue(bytes));
    } catch {
      // Corrupt or truncated cache payload: evict and fall through to origin.
      await this.cache.delete(url);
      return null;
    }

    if (entry === null) {
      await this.cache.delete(url);
      return null;
    }

    // Enforce exact millisecond TTL even though HTTP `max-age` has 1-second resolution.
    if (nowMs >= entry.expiresAtMs) {
      await this.cache.delete(url);
      return null;
    }

    return entry;
  }

  async set(cacheKey: string, entry: ReadCacheEntry, ttlMs: number): Promise<void> {
    const url = this.urlForKey(cacheKey);
    const maxAgeSeconds = Math.max(1, Math.ceil(ttlMs / 1_000));
    const body = encodeJsonValue({
      v: entry.value,
      rv: entry.version,
      s: entry.storedAtMs,
      e: entry.expiresAtMs,
      ...(entry.keyExpiresAtMs !== undefined ? { ke: entry.keyExpiresAtMs } : {}),
    });
    const response = new Response(new Uint8Array(body), {
      status: 200,
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": `public, max-age=${maxAgeSeconds}`,
      },
    });
    await this.cache.put(url, response);
  }

  async delete(cacheKey: string): Promise<void> {
    await this.cache.delete(this.urlForKey(cacheKey));
  }
}

// Any KEYSTONE table handle (`KeystoneClient`, `KeystoneTable` RPC stub, or custom test double).
export interface KeystoneTableHandle<
  TScanArgs extends readonly unknown[] = readonly never[],
  TScanResult = unknown,
> {
  put(key: TupleKey, value: JsonValue, options?: PutOptions): Promise<PutResult>;
  batchPut?(items: readonly BatchPutItem[]): Promise<readonly PutResult[]>;
  get(key: TupleKey): Promise<GetResult>;
  batchGet?(keys: readonly TupleKey[]): Promise<readonly GetResult[]>;
  rm(key: TupleKey, options?: RmOptions): Promise<RmResult>;
  batchRm?(items: readonly (BatchRmItem | TupleKey | OrderedTerm)[]): Promise<readonly RmResult[]>;
  rmRange?(prefix: TupleKey, options?: RmRangeOptions): Promise<RmRangeResult>;
  dropTable?(): Promise<DropTableResult>;
  tx?(request: TxRequest): Promise<TxResult>;
  scan(...args: TScanArgs): Promise<TScanResult>;
}

export interface KeystoneReadCacheOptions {
  readonly namespace?: string;
  readonly ttlMs?: number;
  readonly staleAfterMs?: number;
  readonly shouldCache?: (value: JsonValue) => boolean;
  readonly l1MaxEntries?: number;
  readonly l1?: ReadCacheStore;
  readonly l2?: ReadCacheStore;
  readonly waitUntil?: (promise: Promise<unknown>) => void;
  readonly now?: () => number;
  readonly traceColo?: number;
}

const DEFAULT_SHOULD_CACHE = (): boolean => true;

function normalizeKey(key: TupleKey | OrderedTerm): {
  readonly term: OrderedTerm;
  readonly tuple: TupleKey;
} {
  if (key instanceof OrderedTerm) {
    return { term: key, tuple: key.decode() };
  }
  return { term: OrderedTerm.encode(key), tuple: key };
}

function validateCacheOptions(options: KeystoneReadCacheOptions): {
  readonly ttlMs: number;
  readonly staleAfterMs: number | undefined;
  readonly l1MaxEntries: number;
} {
  const ttlMs = options.ttlMs ?? DEFAULT_READ_CACHE_TTL_MS;
  if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
    throw new RangeError(`KeystoneReadCache ttlMs must be a positive finite number, got ${ttlMs}`);
  }
  const staleAfterMs = options.staleAfterMs;
  if (
    staleAfterMs !== undefined &&
    (!Number.isFinite(staleAfterMs) || staleAfterMs < 0 || staleAfterMs >= ttlMs)
  ) {
    throw new RangeError(
      `KeystoneReadCache staleAfterMs must be >= 0 and < ttlMs (${ttlMs}), got ${staleAfterMs}`,
    );
  }
  const l1MaxEntries = options.l1MaxEntries ?? DEFAULT_L1_MAX_ENTRIES;
  if (!Number.isSafeInteger(l1MaxEntries) || l1MaxEntries < 0) {
    throw new RangeError(
      `KeystoneReadCache l1MaxEntries must be a non-negative integer, got ${l1MaxEntries}`,
    );
  }
  return { ttlMs, staleAfterMs, l1MaxEntries };
}

export class KeystoneReadCache<
  TScanArgs extends readonly unknown[] = readonly never[],
  TScanResult = unknown,
> {
  private readonly table: KeystoneTableHandle<TScanArgs, TScanResult>;
  private readonly namespace: string;
  private readonly ttlMs: number;
  private readonly staleAfterMs: number | undefined;
  private readonly shouldCache: (value: JsonValue) => boolean;
  private readonly l1: ReadCacheStore | undefined;
  private readonly l2: ReadCacheStore | undefined;
  private readonly waitUntil: ((promise: Promise<unknown>) => void) | undefined;
  private readonly now: () => number;
  private readonly traceColo: number;
  private readonly generations = new Map<string, number>();
  private readonly inFlightRefs = new Map<string, number>();
  private readonly swrInFlight = new Set<string>();
  private readonly l2TrackedKeys = new Map<string, OrderedTerm>();
  private l2Epoch = 0;

  constructor(
    table: KeystoneTableHandle<TScanArgs, TScanResult>,
    options: KeystoneReadCacheOptions = {},
  ) {
    const validated = validateCacheOptions(options);
    this.table = table;
    this.namespace = encodeURIComponent(options.namespace ?? DEFAULT_NAMESPACE);
    this.ttlMs = validated.ttlMs;
    this.staleAfterMs = validated.staleAfterMs;
    this.shouldCache = options.shouldCache ?? DEFAULT_SHOULD_CACHE;
    this.l2 = options.l2;
    this.waitUntil = options.waitUntil;
    this.now = options.now ?? Date.now;
    this.traceColo = options.traceColo ?? 0;

    if (options.l1 !== undefined) {
      this.l1 = options.l1;
    } else if (validated.l1MaxEntries > 0) {
      this.l1 = new MemoryReadCacheStore({
        maxEntries: validated.l1MaxEntries,
        onEvict: (cacheKey, reason) => {
          KEYSTONE_TRACE.emit("keystone-read-cache", "cache_expire", {
            colo: this.traceColo,
            cacheKey,
            reason,
          });
        },
      });
    } else {
      this.l1 = undefined;
    }
  }

  private buildCacheKey(term: OrderedTerm): string {
    return this.l2Epoch === 0
      ? `${this.namespace}/${term.toHex()}`
      : `${this.namespace}:e${this.l2Epoch}/${term.toHex()}`;
  }

  private getGeneration(cacheKey: string): number {
    return this.generations.get(cacheKey) ?? 0;
  }

  private acquireInFlight(cacheKey: string): number {
    this.inFlightRefs.set(cacheKey, (this.inFlightRefs.get(cacheKey) ?? 0) + 1);
    return this.getGeneration(cacheKey);
  }

  private releaseInFlight(cacheKey: string): void {
    const remaining = (this.inFlightRefs.get(cacheKey) ?? 0) - 1;
    if (remaining <= 0) {
      this.inFlightRefs.delete(cacheKey);
      this.generations.delete(cacheKey);
    } else {
      this.inFlightRefs.set(cacheKey, remaining);
    }
  }

  private bumpGeneration(cacheKey: string): number {
    // Only need to bump generation when a concurrent read/SWR/write holds a ref on this key,
    // keeping `generations` strictly bounded by in-flight concurrency instead of growing forever.
    if (!this.inFlightRefs.has(cacheKey)) {
      return 0;
    }
    const next = this.getGeneration(cacheKey) + 1;
    this.generations.set(cacheKey, next);
    return next;
  }

  private buildCacheEntry(
    value: JsonValue,
    version: LamportVersion,
    storedAtMs: number,
    keyExpiresAtMs?: number,
  ): { readonly entry: ReadCacheEntry; readonly ttlMs: number } | null {
    const cacheExpiresAtMs =
      keyExpiresAtMs !== undefined
        ? Math.min(storedAtMs + this.ttlMs, keyExpiresAtMs)
        : storedAtMs + this.ttlMs;
    const effectiveTtlMs = cacheExpiresAtMs - storedAtMs;
    if (effectiveTtlMs <= 0) {
      return null;
    }
    return {
      entry: {
        value,
        version,
        storedAtMs,
        expiresAtMs: cacheExpiresAtMs,
        ...(keyExpiresAtMs !== undefined ? { keyExpiresAtMs } : {}),
      },
      ttlMs: effectiveTtlMs,
    };
  }

  private shouldTriggerSwr(entry: ReadCacheEntry, nowMs: number): boolean {
    if (this.staleAfterMs === undefined) return false;
    return nowMs - entry.storedAtMs >= this.staleAfterMs;
  }

  private async storeEntry(
    cacheKey: string,
    entry: ReadCacheEntry,
    ttlMs: number,
    term?: OrderedTerm,
  ): Promise<void> {
    const writes: Promise<void>[] = [];
    if (this.l1 !== undefined) {
      writes.push(Promise.resolve(this.l1.set(cacheKey, entry, ttlMs)));
    }
    if (this.l2 !== undefined) {
      if (term !== undefined) {
        if (this.l2TrackedKeys.has(cacheKey)) {
          this.l2TrackedKeys.delete(cacheKey);
        } else if (this.l2TrackedKeys.size >= 4_096) {
          const oldest = this.l2TrackedKeys.keys().next();
          if (!oldest.done) this.l2TrackedKeys.delete(oldest.value);
        }
        this.l2TrackedKeys.set(cacheKey, term);
      }
      writes.push(Promise.resolve(this.l2.set(cacheKey, entry, ttlMs)));
    }
    if (writes.length > 0) {
      await Promise.all(writes);
    }
  }

  private async evictKey(cacheKey: string): Promise<void> {
    this.l2TrackedKeys.delete(cacheKey);
    const deletes: Promise<void>[] = [];
    if (this.l1 !== undefined) {
      deletes.push(Promise.resolve(this.l1.delete(cacheKey)));
    }
    if (this.l2 !== undefined) {
      deletes.push(Promise.resolve(this.l2.delete(cacheKey)));
    }
    if (deletes.length > 0) {
      await Promise.all(deletes);
    }
  }

  private async runSwrRefresh(
    tuple: TupleKey,
    term: OrderedTerm,
    cacheKey: string,
    generation: number,
  ): Promise<void> {
    try {
      const result = await this.table.get(tuple);
      if (this.getGeneration(cacheKey) !== generation) {
        return;
      }
      const cacheable = result.found && this.shouldCache(result.value);
      KEYSTONE_TRACE.emit("keystone-read-cache", "swr_refresh", {
        colo: this.traceColo,
        key: term.toBytes(),
        found: result.found,
        cacheable,
      });
      if (cacheable) {
        const refreshedAtMs = this.now();
        const built = this.buildCacheEntry(
          result.value,
          result.version,
          refreshedAtMs,
          result.expiresAtMs,
        );
        if (built !== null) {
          await this.storeEntry(cacheKey, built.entry, built.ttlMs, term);
        } else {
          await this.evictKey(cacheKey);
        }
      } else {
        await this.evictKey(cacheKey);
      }
    } catch {
      // SWR refresh is best-effort; transient origin errors leave the entry to expire at TTL.
    } finally {
      this.swrInFlight.delete(cacheKey);
      this.releaseInFlight(cacheKey);
    }
  }

  private scheduleSwrRefresh(tuple: TupleKey, term: OrderedTerm, cacheKey: string): void {
    if (this.swrInFlight.has(cacheKey)) return;
    this.swrInFlight.add(cacheKey);
    const generation = this.acquireInFlight(cacheKey);
    const refreshPromise = this.runSwrRefresh(tuple, term, cacheKey, generation);
    if (this.waitUntil !== undefined) {
      this.waitUntil(refreshPromise);
    } else {
      void refreshPromise;
    }
  }

  async get(key: TupleKey | OrderedTerm): Promise<GetResult> {
    const { term, tuple } = normalizeKey(key);
    const cacheKey = this.buildCacheKey(term);
    const nowMs = this.now();
    const generation = this.acquireInFlight(cacheKey);

    try {
      if (this.l1 !== undefined) {
        const l1Hit = await this.l1.get(cacheKey, nowMs);
        if (l1Hit !== null && nowMs < l1Hit.expiresAtMs) {
          KEYSTONE_TRACE.emit("keystone-read-cache", "get", {
            colo: this.traceColo,
            key: term.toBytes(),
            hit: true,
            tier: "l1",
          });
          if (this.shouldTriggerSwr(l1Hit, nowMs)) {
            this.scheduleSwrRefresh(tuple, term, cacheKey);
          }
          return {
            found: true,
            value: structuredClone(l1Hit.value),
            version: l1Hit.version,
            ...(l1Hit.keyExpiresAtMs !== undefined ? { expiresAtMs: l1Hit.keyExpiresAtMs } : {}),
          };
        }
      }

      if (this.l2 !== undefined) {
        const l2Hit = await this.l2.get(cacheKey, nowMs);
        if (l2Hit !== null && nowMs < l2Hit.expiresAtMs) {
          if (this.l1 !== undefined && this.getGeneration(cacheKey) === generation) {
            await this.l1.set(cacheKey, l2Hit, Math.max(1, l2Hit.expiresAtMs - nowMs));
          }
          KEYSTONE_TRACE.emit("keystone-read-cache", "get", {
            colo: this.traceColo,
            key: term.toBytes(),
            hit: true,
            tier: "l2",
          });
          if (this.shouldTriggerSwr(l2Hit, nowMs)) {
            this.scheduleSwrRefresh(tuple, term, cacheKey);
          }
          return {
            found: true,
            value: structuredClone(l2Hit.value),
            version: l2Hit.version,
            ...(l2Hit.keyExpiresAtMs !== undefined ? { expiresAtMs: l2Hit.keyExpiresAtMs } : {}),
          };
        }
      }

      const result = await this.table.get(tuple);
      const cacheable = result.found && this.shouldCache(result.value);
      KEYSTONE_TRACE.emit("keystone-read-cache", "get", {
        colo: this.traceColo,
        key: term.toBytes(),
        hit: false,
        found: result.found,
        cacheable,
      });

      if (cacheable && this.getGeneration(cacheKey) === generation) {
        const storedAtMs = this.now();
        const built = this.buildCacheEntry(
          result.value,
          result.version,
          storedAtMs,
          result.expiresAtMs,
        );
        if (built !== null) {
          await this.storeEntry(cacheKey, built.entry, built.ttlMs, term);
        }
      }

      return result;
    } finally {
      this.releaseInFlight(cacheKey);
    }
  }

  async put(
    key: TupleKey | OrderedTerm,
    value: JsonValue,
    options?: PutOptions,
  ): Promise<PutResult> {
    const { term, tuple } = normalizeKey(key);
    const cacheKey = this.buildCacheKey(term);
    this.bumpGeneration(cacheKey);
    let result: PutResult;
    try {
      result = await this.table.put(tuple, value, options);
    } catch (err) {
      // Evict on uncertain transport/runtime failure so a committed write never serves stale cache.
      this.bumpGeneration(cacheKey);
      await this.evictKey(cacheKey);
      throw err;
    }
    if (result.swapped) {
      this.bumpGeneration(cacheKey);
      await this.evictKey(cacheKey);
      KEYSTONE_TRACE.emit("keystone-read-cache", "put", {
        colo: this.traceColo,
        key: term.toBytes(),
        value,
        cacheable: this.shouldCache(value),
      });
    }
    return result;
  }

  async rm(key: TupleKey | OrderedTerm, options?: RmOptions): Promise<RmResult> {
    const { term, tuple } = normalizeKey(key);
    const cacheKey = this.buildCacheKey(term);
    this.bumpGeneration(cacheKey);
    let result: RmResult;
    try {
      result = await this.table.rm(tuple, options);
    } catch (err) {
      // Evict on uncertain transport/runtime failure so a committed delete never serves stale cache.
      this.bumpGeneration(cacheKey);
      await this.evictKey(cacheKey);
      throw err;
    }
    this.bumpGeneration(cacheKey);
    await this.evictKey(cacheKey);
    if (result.deleted) {
      KEYSTONE_TRACE.emit("keystone-read-cache", "delete", {
        colo: this.traceColo,
        key: term.toBytes(),
      });
    }
    return result;
  }

  async tx(request: TxRequest): Promise<TxResult> {
    if (typeof this.table.tx !== "function") {
      throw new Error("Underlying table handle does not support tx()");
    }
    const mutatedCacheKeys = new Set<string>();
    for (const op of request.ops) {
      const { term } = normalizeKey(op.key);
      const cacheKey = this.buildCacheKey(term);
      mutatedCacheKeys.add(cacheKey);
    }
    for (const cacheKey of mutatedCacheKeys) {
      this.bumpGeneration(cacheKey);
    }
    const evictAll = async (): Promise<void> => {
      await Promise.all(
        Array.from(mutatedCacheKeys, async (cacheKey) => {
          this.bumpGeneration(cacheKey);
          await this.evictKey(cacheKey);
        }),
      );
    };
    let result: TxResult;
    try {
      result = await this.table.tx(request);
    } catch (err) {
      // Evict on uncertain transport/runtime failure so a committed write never serves stale cache.
      await evictAll();
      throw err;
    }
    if (result.committed) {
      await evictAll();
    }
    return result;
  }

  async batchGet(keys: readonly (TupleKey | OrderedTerm)[]): Promise<readonly GetResult[]> {
    if (keys.length === 0) return [];
    const normalized = keys.map((k) => {
      const { term, tuple } = normalizeKey(k);
      return { term, tuple, cacheKey: this.buildCacheKey(term) };
    });
    const results: Array<GetResult | undefined> = Array.from(
      { length: normalized.length },
      () => undefined,
    );
    const missIndices: number[] = [];
    const generations: number[] = [];

    for (let i = 0; i < normalized.length; i += 1) {
      const item = normalized[i]!;
      generations.push(this.acquireInFlight(item.cacheKey));
    }

    try {
      const nowMs = this.now();
      for (let i = 0; i < normalized.length; i += 1) {
        const item = normalized[i]!;
        if (this.l1 !== undefined) {
          const l1Hit = await this.l1.get(item.cacheKey, nowMs);
          if (l1Hit !== null && nowMs < l1Hit.expiresAtMs) {
            if (this.shouldTriggerSwr(l1Hit, nowMs)) {
              this.scheduleSwrRefresh(item.tuple, item.term, item.cacheKey);
            }
            results[i] = {
              found: true,
              value: structuredClone(l1Hit.value),
              version: l1Hit.version,
              ...(l1Hit.keyExpiresAtMs !== undefined ? { expiresAtMs: l1Hit.keyExpiresAtMs } : {}),
            };
            continue;
          }
        }
        if (this.l2 !== undefined) {
          const l2Hit = await this.l2.get(item.cacheKey, nowMs);
          if (l2Hit !== null && nowMs < l2Hit.expiresAtMs) {
            if (this.l1 !== undefined && this.getGeneration(item.cacheKey) === generations[i]) {
              await this.l1.set(item.cacheKey, l2Hit, Math.max(1, l2Hit.expiresAtMs - nowMs));
            }
            if (this.shouldTriggerSwr(l2Hit, nowMs)) {
              this.scheduleSwrRefresh(item.tuple, item.term, item.cacheKey);
            }
            results[i] = {
              found: true,
              value: structuredClone(l2Hit.value),
              version: l2Hit.version,
              ...(l2Hit.keyExpiresAtMs !== undefined ? { expiresAtMs: l2Hit.keyExpiresAtMs } : {}),
            };
            continue;
          }
        }
        missIndices.push(i);
      }

      if (missIndices.length > 0) {
        const missTuples = missIndices.map((idx) => normalized[idx]!.tuple);
        const fetched =
          typeof this.table.batchGet === "function"
            ? await this.table.batchGet(missTuples)
            : await Promise.all(missTuples.map((tuple) => this.table.get(tuple)));
        const storedAtMs = this.now();
        await Promise.all(
          missIndices.map(async (origIdx, j) => {
            const res = fetched[j]!;
            results[origIdx] = res;
            const item = normalized[origIdx]!;
            if (
              res.found &&
              this.shouldCache(res.value) &&
              this.getGeneration(item.cacheKey) === generations[origIdx]
            ) {
              const built = this.buildCacheEntry(
                res.value,
                res.version,
                storedAtMs,
                res.expiresAtMs,
              );
              if (built !== null) {
                await this.storeEntry(item.cacheKey, built.entry, built.ttlMs, item.term);
              }
            }
          }),
        );
      }

      return results as readonly GetResult[];
    } finally {
      for (const item of normalized) {
        this.releaseInFlight(item.cacheKey);
      }
    }
  }

  async batchPut(items: readonly BatchPutItem[]): Promise<readonly PutResult[]> {
    if (items.length === 0) return [];
    const cacheKeys = new Set<string>();
    for (const item of items) {
      const { term } = normalizeKey(item.key);
      cacheKeys.add(this.buildCacheKey(term));
    }
    for (const ck of cacheKeys) this.bumpGeneration(ck);
    const evictAll = async (): Promise<void> => {
      await Promise.all(
        Array.from(cacheKeys, async (ck) => {
          this.bumpGeneration(ck);
          await this.evictKey(ck);
        }),
      );
    };
    try {
      const res =
        typeof this.table.batchPut === "function"
          ? await this.table.batchPut(items)
          : await Promise.all(
              items.map((item) =>
                this.table.put(normalizeKey(item.key).tuple, item.value, item.options),
              ),
            );
      await evictAll();
      return res;
    } catch (err) {
      await evictAll();
      throw err;
    }
  }

  async batchRm(
    items: readonly (BatchRmItem | TupleKey | OrderedTerm)[],
  ): Promise<readonly RmResult[]> {
    if (items.length === 0) return [];
    const cacheKeys = new Set<string>();
    for (const raw of items) {
      const key =
        !Array.isArray(raw) && !(raw instanceof OrderedTerm) ? (raw as BatchRmItem).key : raw;
      const { term } = normalizeKey(key);
      cacheKeys.add(this.buildCacheKey(term));
    }
    for (const ck of cacheKeys) this.bumpGeneration(ck);
    const evictAll = async (): Promise<void> => {
      await Promise.all(
        Array.from(cacheKeys, async (ck) => {
          this.bumpGeneration(ck);
          await this.evictKey(ck);
        }),
      );
    };
    try {
      const res =
        typeof this.table.batchRm === "function"
          ? await this.table.batchRm(items)
          : await Promise.all(
              items.map((raw) => {
                const isObj = !Array.isArray(raw) && !(raw instanceof OrderedTerm);
                const key = isObj ? (raw as BatchRmItem).key : raw;
                const opts = isObj ? (raw as BatchRmItem).options : undefined;
                return this.table.rm(normalizeKey(key).tuple, opts);
              }),
            );
      await evictAll();
      return res;
    } catch (err) {
      await evictAll();
      throw err;
    }
  }

  private async invalidateL2All(): Promise<void> {
    this.l2Epoch += 1;
    const tracked = Array.from(this.l2TrackedKeys.keys());
    this.l2TrackedKeys.clear();
    if (this.l2 === undefined) return;
    if (this.l2.clear !== undefined) {
      await this.l2.clear();
      return;
    }
    if (tracked.length > 0) {
      await Promise.all(tracked.map((ck) => Promise.resolve(this.l2!.delete(ck))));
    }
  }

  async rmRange(prefix: TupleKey | OrderedTerm, options?: RmRangeOptions): Promise<RmRangeResult> {
    if (typeof this.table.rmRange !== "function") {
      throw new Error("Underlying table handle does not support rmRange()");
    }
    const { tuple } = normalizeKey(prefix);
    const bumpAll = async (): Promise<void> => {
      for (const ck of this.inFlightRefs.keys()) {
        this.bumpGeneration(ck);
      }
      if (this.l1?.clear !== undefined) {
        await this.l1.clear();
      }
      await this.invalidateL2All();
    };
    try {
      const res = await this.table.rmRange(tuple, options);
      await bumpAll();
      return res;
    } catch (err) {
      await bumpAll();
      throw err;
    }
  }

  async dropTable(): Promise<DropTableResult> {
    if (typeof this.table.dropTable !== "function") {
      throw new Error("Underlying table handle does not support dropTable()");
    }
    const bumpAll = async (): Promise<void> => {
      for (const ck of this.inFlightRefs.keys()) {
        this.bumpGeneration(ck);
      }
      if (this.l1?.clear !== undefined) {
        await this.l1.clear();
      }
      await this.invalidateL2All();
    };
    try {
      const res = await this.table.dropTable();
      await bumpAll();
      return res;
    } catch (err) {
      await bumpAll();
      throw err;
    }
  }

  async invalidate(key: TupleKey | OrderedTerm): Promise<void> {
    const { term } = normalizeKey(key);
    const cacheKey = this.buildCacheKey(term);
    this.bumpGeneration(cacheKey);
    await this.evictKey(cacheKey);
    KEYSTONE_TRACE.emit("keystone-read-cache", "cache_expire", {
      colo: this.traceColo,
      key: term.toBytes(),
      reason: "manual",
    });
  }

  scan(...args: TScanArgs): Promise<TScanResult> {
    return this.table.scan(...args);
  }

  [Symbol.dispose](): void {
    const disposeFn: unknown = Reflect.get(this.table, Symbol.dispose);
    if (typeof disposeFn === "function") {
      Reflect.apply(disposeFn, this.table, []);
    }
  }
}
