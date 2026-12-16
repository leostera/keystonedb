import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  encodeJsonValue,
  LamportVersion,
  OrderedTerm,
  type JsonObject,
  type JsonValue,
  type TupleKey,
} from "@keystonedb/shared";
import type { GetResult, PutCondition, PutResult, RmResult } from "../src/client.ts";
import {
  KeystoneReadCache,
  MemoryReadCacheStore,
  WorkersCacheStore,
  type KeystoneTableHandle,
  type WorkersCacheLike,
} from "../src/read-cache.ts";

interface ScanPage {
  readonly entries: readonly { readonly key: TupleKey; readonly value: JsonValue }[];
  readonly cursor: string | null;
}

// Deterministic in-memory KEYSTONE table with operation counters and optional read hooks.
class FakeKeystoneTable implements KeystoneTableHandle<
  [prefix: TupleKey, limit?: number],
  ScanPage
> {
  readonly rows = new Map<
    string,
    { readonly key: TupleKey; readonly value: JsonValue; readonly version: LamportVersion }
  >();
  private clock = LamportVersion.ZERO;
  getCount = 0;
  putCount = 0;
  rmCount = 0;
  scanCount = 0;
  disposed = false;
  onBeforeGet: ((keyHex: string) => Promise<void>) | undefined;

  async put(key: TupleKey, value: JsonValue, condition?: PutCondition): Promise<PutResult> {
    this.putCount += 1;
    const hex = OrderedTerm.encode(key).toHex();
    const existing = this.rows.get(hex);

    if (condition !== undefined) {
      if ("ifAbsent" in condition) {
        if (existing !== undefined) {
          return {
            swapped: false,
            value: structuredClone(existing.value),
            previous: structuredClone(existing.value),
            version: existing.version,
          };
        }
      } else if ("expectedVersion" in condition) {
        if (existing === undefined || existing.version !== condition.expectedVersion) {
          return {
            swapped: false,
            value: existing !== undefined ? structuredClone(existing.value) : undefined,
            previous: existing !== undefined ? structuredClone(existing.value) : undefined,
            ...(existing !== undefined ? { version: existing.version } : {}),
          };
        }
      } else {
        const expectedBytes = encodeJsonValue(condition.expected);
        const existingBytes = existing !== undefined ? encodeJsonValue(existing.value) : null;
        const matches =
          existingBytes !== null &&
          existingBytes.length === expectedBytes.length &&
          existingBytes.every((b, i) => b === expectedBytes[i]);
        if (!matches) {
          return {
            swapped: false,
            value: existing !== undefined ? structuredClone(existing.value) : undefined,
            previous: existing !== undefined ? structuredClone(existing.value) : undefined,
            ...(existing !== undefined ? { version: existing.version } : {}),
          };
        }
      }
    }

    const stored = structuredClone(value);
    this.clock = LamportVersion.next(this.clock);
    this.rows.set(hex, { key, value: stored, version: this.clock });
    return {
      swapped: true,
      value: structuredClone(stored),
      previous: existing !== undefined ? structuredClone(existing.value) : undefined,
      version: this.clock,
    };
  }

  async get(key: TupleKey): Promise<GetResult> {
    const hex = OrderedTerm.encode(key).toHex();
    if (this.onBeforeGet !== undefined) {
      await this.onBeforeGet(hex);
    }
    this.getCount += 1;
    const existing = this.rows.get(hex);
    if (existing === undefined) {
      return { found: false, value: undefined };
    }
    return { found: true, value: structuredClone(existing.value), version: existing.version };
  }

  async rm(key: TupleKey): Promise<RmResult> {
    this.rmCount += 1;
    const hex = OrderedTerm.encode(key).toHex();
    const existing = this.rows.get(hex);
    if (existing === undefined) {
      return { deleted: false, previous: undefined };
    }
    this.rows.delete(hex);
    return { deleted: true, previous: structuredClone(existing.value) };
  }

  async scan(prefix: TupleKey, limit = 100): Promise<ScanPage> {
    this.scanCount += 1;
    const prefixHex = OrderedTerm.encode(prefix).toHex();
    const entries: { readonly key: TupleKey; readonly value: JsonValue }[] = [];
    for (const [hex, row] of this.rows) {
      if (hex.startsWith(prefixHex)) {
        entries.push({ key: row.key, value: structuredClone(row.value) });
        if (entries.length >= limit) break;
      }
    }
    return { entries, cursor: null };
  }

  [Symbol.dispose](): void {
    this.disposed = true;
  }
}

class MockWorkersCache implements WorkersCacheLike {
  readonly stored = new Map<string, { readonly body: Uint8Array; readonly cacheControl: string }>();

  async match(request: string): Promise<Response | undefined> {
    const item = this.stored.get(request);
    if (item === undefined) return undefined;
    return new Response(new Uint8Array(item.body), {
      status: 200,
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": item.cacheControl,
      },
    });
  }

  async put(request: string, response: Response): Promise<void> {
    const bytes = new Uint8Array(await response.arrayBuffer());
    const cacheControl = response.headers.get("cache-control") ?? "";
    this.stored.set(request, { body: bytes, cacheControl });
  }

  async delete(request: string): Promise<boolean> {
    return this.stored.delete(request);
  }
}

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isReadyArtifact(value: JsonValue): boolean {
  return isJsonObject(value) && value["status"] === "ready";
}

describe("KeystoneReadCache", () => {
  test("never caches negative lookups (found: false) so newly created keys are immediately visible", async () => {
    const table = new FakeKeystoneTable();
    const l1 = new MemoryReadCacheStore(16);
    const l2 = new MemoryReadCacheStore(16);
    let nowMs = 1_000;

    const cached = new KeystoneReadCache(table, {
      namespace: "records",
      ttlMs: 5_000,
      l1,
      l2,
      now: () => nowMs,
    });

    const key: TupleKey = ["acc-1", "ns-1", "repo-1"];

    // Repeated misses always hit origin and never populate L1 or L2.
    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
    expect(table.getCount).toBe(2);
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);

    // Remote colo creates the key directly on the authoritative table.
    await table.put(key, { status: "ready", rev: 1 });

    // Local colo immediately sees the newly created row (no negative cache poisoning).
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", rev: 1 },
    });
    expect(table.getCount).toBe(3);
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);

    // Subsequent read hits L1 without touching origin.
    nowMs += 1_000;
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", rev: 1 },
    });
    expect(table.getCount).toBe(3);

    // JSON `null` IS a found row (distinct from missing) and IS cached.
    const nullKey: TupleKey = ["acc-1", "ns-1", "nullable"];
    await table.put(nullKey, null);
    expect(await cached.get(nullKey)).toMatchObject({ found: true, value: null });
    expect(await cached.get(nullKey)).toMatchObject({ found: true, value: null });
    expect(table.getCount).toBe(4);
  });

  test("respects shouldCache predicate and only caches matching states", async () => {
    const table = new FakeKeystoneTable();
    const l1 = new MemoryReadCacheStore(16);
    const l2 = new MemoryReadCacheStore(16);

    const cached = new KeystoneReadCache(table, {
      namespace: "records",
      ttlMs: 5_000,
      shouldCache: isReadyArtifact,
      l1,
      l2,
      now: () => 10_000,
    });

    const key: TupleKey = ["artifact", "a-1"];
    await table.put(key, { status: "pending", step: 1 });

    // Uncacheable state passes through every time.
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "pending", step: 1 },
    });
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "pending", step: 1 },
    });
    expect(table.getCount).toBe(2);
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);

    // Transition to ready on origin -> first get caches, second get serves from L1.
    await table.put(key, { status: "ready", url: "r2://bucket/a-1" });
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", url: "r2://bucket/a-1" },
    });
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", url: "r2://bucket/a-1" },
    });
    expect(table.getCount).toBe(3);
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);
  });

  test("evicts local L1 and L2 immediately on put and rm (same-colo RYW and RYD)", async () => {
    const table = new FakeKeystoneTable();
    const l1 = new MemoryReadCacheStore(16);
    const l2 = new MemoryReadCacheStore(16);

    const cached = new KeystoneReadCache(table, {
      namespace: "users",
      ttlMs: 5_000,
      l1,
      l2,
      now: () => 1_000,
    });

    const key: TupleKey = ["user", 42n];
    await cached.put(key, { name: "Ada" });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Ada" } });
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);

    // Failed CAS does not mutate origin and does not drop the valid cached entry.
    const failedCas = await cached.put(key, { name: "Grace" }, { expected: { name: "Wrong" } });
    expect(failedCas.swapped).toBe(false);
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);

    // Successful put evicts local L1 + L2 so next read sees the new value immediately.
    const swapped = await cached.put(key, { name: "Ada Lovelace" }, { expected: { name: "Ada" } });
    expect(swapped.swapped).toBe(true);
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Ada Lovelace" } });
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);

    // rm evicts local L1 + L2 so next read sees absence immediately (RYD).
    const removed = await cached.rm(key);
    expect(removed).toMatchObject({ deleted: true, previous: { name: "Ada Lovelace" } });
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);
    expect(await cached.get(key)).toEqual({ found: false, value: undefined });

    // Even if another colo deleted the key while local cache was warm, local rm still evicts.
    await table.put(key, { name: "Stale" });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Stale" } });
    await table.rm(key);
    expect(await cached.rm(key)).toMatchObject({ deleted: false, previous: undefined });
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);
    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
  });

  test("enforces bounded L1 LRU capacity, recency promotion, and value isolation", async () => {
    const table = new FakeKeystoneTable();
    const l1 = new MemoryReadCacheStore(2);

    const cached = new KeystoneReadCache(table, {
      namespace: "lru",
      ttlMs: 10_000,
      l1,
      now: () => 5_000,
    });

    const k1: TupleKey = ["k", 1];
    const k2: TupleKey = ["k", 2];
    const k3: TupleKey = ["k", 3];
    await table.put(k1, { tag: "one" });
    await table.put(k2, { tag: "two" });
    await table.put(k3, { tag: "three" });

    // Fill L1 to capacity (k1, k2).
    const r1 = await cached.get(k1);
    expect(r1).toMatchObject({ found: true, value: { tag: "one" } });
    await cached.get(k2);
    expect(l1.size).toBe(2);
    expect(table.getCount).toBe(2);

    // Mutating a returned object must not corrupt the cached copy.
    if (r1.found && isJsonObject(r1.value)) {
      Object.assign(r1.value, { tag: "mutated" });
    }

    // Touch k1 again so k1 becomes MRU and k2 becomes LRU.
    expect(await cached.get(k1)).toMatchObject({ found: true, value: { tag: "one" } });
    expect(table.getCount).toBe(2);

    // Fetching k3 evicts LRU key k2 while preserving k1 and k3.
    await cached.get(k3);
    expect(l1.size).toBe(2);
    expect(table.getCount).toBe(3);

    // k1 and k3 are still hits; k2 is now a miss.
    await cached.get(k1);
    await cached.get(k3);
    expect(table.getCount).toBe(3);
    await cached.get(k2);
    expect(table.getCount).toBe(4);
  });

  test("supports SWR background refresh via waitUntil, coalescing, and deletion eviction", async () => {
    const table = new FakeKeystoneTable();
    let nowMs = 1_000;
    const pendingBg: Promise<unknown>[] = [];

    const cached = new KeystoneReadCache(table, {
      namespace: "swr",
      ttlMs: 5_000,
      staleAfterMs: 2_000,
      shouldCache: isReadyArtifact,
      waitUntil: (promise) => {
        pendingBg.push(promise);
      },
      now: () => nowMs,
    });

    const key: TupleKey = ["doc", "hot"];
    await table.put(key, { status: "ready", version: 1 });

    // Cold miss populates cache at t=1000.
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", version: 1 },
    });
    expect(table.getCount).toBe(1);
    expect(pendingBg.length).toBe(0);

    // Before staleAfterMs (t=2500, age=1500 < 2000): fresh hit, no SWR scheduled.
    nowMs = 2_500;
    await table.put(key, { status: "ready", version: 2 });
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", version: 1 },
    });
    expect(pendingBg.length).toBe(0);

    // Past staleAfterMs (t=3100, age=2100 >= 2000, < 5000): serves v1 and schedules ONE SWR refresh.
    nowMs = 3_100;
    const [hitA, hitB] = await Promise.all([cached.get(key), cached.get(key)]);
    expect(hitA).toMatchObject({ found: true, value: { status: "ready", version: 1 } });
    expect(hitB).toMatchObject({ found: true, value: { status: "ready", version: 1 } });
    expect(pendingBg.length).toBe(1);

    await Promise.all(pendingBg.splice(0));
    expect(table.getCount).toBe(2);

    // Subsequent read serves refreshed v2 from cache without another origin call.
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", version: 2 },
    });
    expect(table.getCount).toBe(2);

    // Remote delete + SWR refresh evicts cache so subsequent reads see absence.
    nowMs = 5_200;
    await table.rm(key);
    expect(await cached.get(key)).toMatchObject({
      found: true,
      value: { status: "ready", version: 2 },
    });
    expect(pendingBg.length).toBe(1);
    await Promise.all(pendingBg.splice(0));

    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
  });

  test("in-flight SWR refresh racing with local put/rm cannot resurrect stale values", async () => {
    const table = new FakeKeystoneTable();
    let nowMs = 1_000;
    const pendingBg: Promise<unknown>[] = [];

    const cached = new KeystoneReadCache(table, {
      namespace: "race",
      ttlMs: 5_000,
      staleAfterMs: 1_000,
      waitUntil: (promise) => {
        pendingBg.push(promise);
      },
      now: () => nowMs,
    });

    const key: TupleKey = ["k", "race"];
    await table.put(key, { rev: 1 });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { rev: 1 } });

    // Hold the background SWR origin read open while a local rm executes.
    let releaseGet: (() => void) | undefined;
    let swrStarted: (() => void) | undefined;
    const swrStartedPromise = new Promise<void>((resolve) => {
      swrStarted = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      releaseGet = resolve;
    });
    table.onBeforeGet = async () => {
      swrStarted?.();
      await gate;
    };

    nowMs = 2_500;
    expect(await cached.get(key)).toMatchObject({ found: true, value: { rev: 1 } });
    await swrStartedPromise;

    // While SWR is in flight, local rm deletes the key.
    await cached.rm(key);

    // Release the slow SWR read — generation mismatch must discard it instead of resurrecting rev: 1.
    table.onBeforeGet = undefined;
    releaseGet?.();
    await Promise.all(pendingBg);

    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
  });

  test("WorkersCacheStore uses synthetic HTTPS URLs, enforces exact ms TTL, and handles corrupt entries", async () => {
    const mockCache = new MockWorkersCache();
    const l2 = new WorkersCacheStore({
      cache: mockCache,
      origin: "https://cache.keystone.test/",
      keyPrefix: "keystonedb-v1",
    });
    const table = new FakeKeystoneTable();
    let nowMs = 10_000;

    const cached = new KeystoneReadCache(table, {
      namespace: "repos",
      ttlMs: 250,
      l1MaxEntries: 0,
      l2,
      now: () => nowMs,
    });

    const key: TupleKey = ["org", "repo"];
    await table.put(key, { id: 7 });

    expect(await cached.get(key)).toMatchObject({ found: true, value: { id: 7 } });
    expect(table.getCount).toBe(1);

    const cacheKey = `repos/${OrderedTerm.encode(key).toHex()}`;
    const expectedUrl = `https://cache.keystone.test/keystonedb-v1/${cacheKey}`;
    expect(l2.urlForKey(cacheKey)).toBe(expectedUrl);
    expect(mockCache.stored.get(expectedUrl)?.cacheControl).toBe("public, max-age=1");

    // At +249ms still a hit on L2.
    nowMs = 10_249;
    expect(await cached.get(key)).toMatchObject({ found: true, value: { id: 7 } });
    expect(table.getCount).toBe(1);

    // At +250ms exact ms expiry triggers even though HTTP max-age rounded up to 1s.
    nowMs = 10_250;
    await table.put(key, { id: 8 });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { id: 8 } });
    expect(table.getCount).toBe(2);

    // Corrupt body in L2 is safely evicted and falls through to origin.
    mockCache.stored.set(expectedUrl, {
      body: new TextEncoder().encode("{not-valid-json"),
      cacheControl: "public, max-age=60",
    });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { id: 8 } });
    expect(table.getCount).toBe(3);
  });

  test("scan passes straight through without caching and dispose forwards cleanly", async () => {
    const table = new FakeKeystoneTable();
    const cached = new KeystoneReadCache(table, { ttlMs: 5_000 });

    await cached.put(["item", 1], { n: 1 });
    await cached.put(["item", 2], { n: 2 });

    const page1 = await cached.scan(["item"], 10);
    const page2 = await cached.scan(["item"], 10);
    expect(page1.entries).toEqual([
      { key: ["item", 1], value: { n: 1 } },
      { key: ["item", 2], value: { n: 2 } },
    ]);
    expect(page2).toEqual(page1);
    expect(table.scanCount).toBe(2);

    cached[Symbol.dispose]();
    expect(table.disposed).toBe(true);
  });

  test("validates configuration boundaries strictly", () => {
    const table = new FakeKeystoneTable();
    expect(() => new KeystoneReadCache(table, { ttlMs: 0 })).toThrow(RangeError);
    expect(() => new KeystoneReadCache(table, { ttlMs: Number.NaN })).toThrow(RangeError);
    expect(() => new KeystoneReadCache(table, { ttlMs: 1_000, staleAfterMs: 1_000 })).toThrow(
      RangeError,
    );
    expect(() => new KeystoneReadCache(table, { ttlMs: 1_000, staleAfterMs: -1 })).toThrow(
      RangeError,
    );
    expect(() => new KeystoneReadCache(table, { l1MaxEntries: -1 })).toThrow(RangeError);
    expect(() => new MemoryReadCacheStore(-5)).toThrow(RangeError);
    expect(() => new WorkersCacheStore()).toThrow(Error);
  });

  test("fast-check property: 2-colo randomized interleaving preserves all 3 read-cache invariants", async () => {
    type Op =
      | {
          readonly kind: "put";
          readonly colo: 0 | 1;
          readonly rev: number;
          readonly ready: boolean;
        }
      | { readonly kind: "rm"; readonly colo: 0 | 1 }
      | { readonly kind: "get"; readonly colo: 0 | 1 }
      | { readonly kind: "tick"; readonly delta: number }
      | { readonly kind: "drainSwr"; readonly colo: 0 | 1 }
      | { readonly kind: "invalidate"; readonly colo: 0 | 1 };

    const opArb: fc.Arbitrary<Op> = fc.oneof(
      fc.record({
        kind: fc.constant("put" as const),
        colo: fc.constantFrom(0 as const, 1 as const),
        rev: fc.integer({ min: 0, max: 5 }),
        ready: fc.boolean(),
      }),
      fc.record({
        kind: fc.constant("rm" as const),
        colo: fc.constantFrom(0 as const, 1 as const),
      }),
      fc.record({
        kind: fc.constant("get" as const),
        colo: fc.constantFrom(0 as const, 1 as const),
      }),
      fc.record({
        kind: fc.constant("tick" as const),
        delta: fc.integer({ min: 1, max: 6 }),
      }),
      fc.record({
        kind: fc.constant("drainSwr" as const),
        colo: fc.constantFrom(0 as const, 1 as const),
      }),
      fc.record({
        kind: fc.constant("invalidate" as const),
        colo: fc.constantFrom(0 as const, 1 as const),
      }),
    );

    const ttlMs = 10;
    const staleAfterMs = 5;
    const key: TupleKey = ["prop", "single-key"];

    await fc.assert(
      fc.asyncProperty(fc.array(opArb, { minLength: 5, maxLength: 45 }), async (ops) => {
        const table = new FakeKeystoneTable();
        let nowMs = 0;

        // Track history of authoritative shard states with [startTime, endTime] intervals
        // so we can verify bounded staleness on every single get().
        interface ShardInterval {
          readonly value: JsonValue | undefined;
          readonly startMs: number;
          endMs: number;
        }
        const history: ShardInterval[] = [{ value: undefined, startMs: 0, endMs: 0 }];
        const recordShardState = (value: JsonValue | undefined): void => {
          const last = history.at(-1);
          if (last !== undefined) {
            last.endMs = nowMs;
          }
          history.push({
            value: value !== undefined ? structuredClone(value) : undefined,
            startMs: nowMs,
            endMs: nowMs,
          });
        };

        const l1s: readonly [MemoryReadCacheStore, MemoryReadCacheStore] = [
          new MemoryReadCacheStore(4),
          new MemoryReadCacheStore(4),
        ];
        const l2s: readonly [MemoryReadCacheStore, MemoryReadCacheStore] = [
          new MemoryReadCacheStore(4),
          new MemoryReadCacheStore(4),
        ];
        const swrQueues: readonly [Promise<unknown>[], Promise<unknown>[]] = [[], []];
        const makeColo = (idx: 0 | 1) =>
          new KeystoneReadCache(table, {
            namespace: "prop",
            ttlMs,
            staleAfterMs,
            shouldCache: isReadyArtifact,
            l1: l1s[idx],
            l2: l2s[idx],
            waitUntil: (promise) => {
              swrQueues[idx].push(promise);
            },
            now: () => nowMs,
            traceColo: idx,
          });
        const colos = [makeColo(0), makeColo(1)] as const;

        let lastWriterColo: number | null = null;
        let currentShardValue: JsonValue | undefined = undefined;

        for (const op of ops) {
          if (op.kind === "tick") {
            nowMs += op.delta;
            const last = history.at(-1);
            if (last !== undefined) last.endMs = nowMs;
            continue;
          }

          const colo = colos[op.colo];
          if (colo === undefined) continue;

          if (op.kind === "put") {
            const val: JsonValue = { status: op.ready ? "ready" : "pending", rev: op.rev };
            await colo.put(key, val);
            currentShardValue = val;
            lastWriterColo = op.colo;
            recordShardState(val);

            // Local caches must be empty immediately after local put.
            expect(l1s[op.colo]?.size).toBe(0);
            expect(l2s[op.colo]?.size).toBe(0);
          } else if (op.kind === "rm") {
            await colo.rm(key);
            currentShardValue = undefined;
            lastWriterColo = op.colo;
            recordShardState(undefined);

            // Local caches must be empty immediately after local rm.
            expect(l1s[op.colo]?.size).toBe(0);
            expect(l2s[op.colo]?.size).toBe(0);
          } else if (op.kind === "invalidate") {
            await colo.invalidate(key);
          } else if (op.kind === "drainSwr") {
            const queue = swrQueues[op.colo];
            if (queue !== undefined && queue.length > 0) {
              await Promise.all(queue.splice(0));
            }
          } else if (op.kind === "get") {
            const res = await colo.get(key);

            // Rule (a.1): if row currently exists on shard, get() MUST NEVER return missing.
            if (currentShardValue !== undefined) {
              expect(res.found).toBe(true);
            }

            // Rule (b): if this colo performed the most recent write/delete, it MUST read its own write/delete.
            if (lastWriterColo === op.colo) {
              if (currentShardValue === undefined) {
                expect(res).toEqual({ found: false, value: undefined });
              } else {
                expect(res).toMatchObject({ found: true, value: currentShardValue });
              }
            }

            // Rule (c): any observed value must have been authoritative strictly within [nowMs - ttlMs, nowMs].
            const observed = res.found ? res.value : undefined;
            const observedJson = observed !== undefined ? JSON.stringify(observed) : undefined;
            const validWindowStart = nowMs - ttlMs;
            const matchedRecent = history.some((interval) => {
              const intervalJson =
                interval.value !== undefined ? JSON.stringify(interval.value) : undefined;
              if (intervalJson !== observedJson) return false;
              if (interval.endMs === nowMs) return true;
              return interval.endMs > validWindowStart;
            });
            expect(matchedRecent).toBe(true);
          }

          // Rule (a.2): L1 and L2 on every colo only ever contain cacheable ("ready") rows, and respect LRU bound.
          const cacheKey = `prop/${OrderedTerm.encode(key).toHex()}`;
          for (const idx of [0, 1] as const) {
            expect(l1s[idx]?.size ?? 0).toBeLessThanOrEqual(4);
            const l1Entry = l1s[idx]?.get(cacheKey, nowMs) ?? null;
            if (l1Entry !== null) {
              expect(isReadyArtifact(l1Entry.value)).toBe(true);
            }
            const l2Entry = l2s[idx]?.get(cacheKey, nowMs) ?? null;
            if (l2Entry !== null) {
              expect(isReadyArtifact(l2Entry.value)).toBe(true);
            }
          }
        }
      }),
      { numRuns: 75 },
    );
  });

  test("rmRange and dropTable invalidate L2 stores without .clear() (WorkersCacheStore RYD)", async () => {
    const table = new FakeKeystoneTable();
    const tableWithBulk = Object.assign(table, {
      async rmRange(prefix: TupleKey) {
        const prefixHex = OrderedTerm.encode(prefix).toHex();
        let deleted = 0;
        for (const k of table.rows.keys()) {
          if (k.startsWith(prefixHex)) {
            table.rows.delete(k);
            deleted += 1;
          }
        }
        return { deleted, pages: 1, hasMore: false };
      },
      async dropTable() {
        const deleted = table.rows.size;
        table.rows.clear();
        return { dropped: true, deletedRows: deleted, shardsDropped: 1 };
      },
    });
    const backing = new Map<string, string>();
    // Store deliberately omits .clear(), matching WorkersCacheStore / caches.default.
    const l2NoClear = {
      async get(cacheKey: string) {
        const raw = backing.get(cacheKey);
        return raw === undefined ? null : JSON.parse(raw);
      },
      async set(cacheKey: string, entry: unknown) {
        backing.set(cacheKey, JSON.stringify(entry));
      },
      async delete(cacheKey: string) {
        backing.delete(cacheKey);
      },
    };

    const cached = new KeystoneReadCache(tableWithBulk, {
      namespace: "workers-l2",
      ttlMs: 30_000,
      l1: new MemoryReadCacheStore(16),
      l2: l2NoClear,
      now: () => 10_000,
    });

    const k1: TupleKey = ["item", 1];
    const k2: TupleKey = ["item", 2];
    await table.put(k1, { v: 1 });
    await table.put(k2, { v: 2 });

    // Warm both L1 and L2.
    expect(await cached.get(k1)).toMatchObject({ found: true, value: { v: 1 } });
    expect(await cached.get(k2)).toMatchObject({ found: true, value: { v: 2 } });
    expect(backing.size).toBe(2);

    // rmRange must invalidate both L1 and L2 so same-colo RYD holds.
    await cached.rmRange(["item"]);
    expect(await cached.get(k1)).toEqual({ found: false, value: undefined });
    expect(await cached.get(k2)).toEqual({ found: false, value: undefined });

    // Re-populate and warm, then verify dropTable invalidates L2 as well.
    await table.put(k1, { v: 10 });
    expect(await cached.get(k1)).toMatchObject({ found: true, value: { v: 10 } });
    await cached.dropTable();
    expect(await cached.get(k1)).toEqual({ found: false, value: undefined });
  });

  test("put and rm evict stale L1 and L2 entries on uncertain transport errors", async () => {
    const table = new FakeKeystoneTable();
    const l1 = new MemoryReadCacheStore(16);
    const l2 = new MemoryReadCacheStore(16);
    let failNextPut = false;
    let failNextRm = false;

    const flakyTable = new Proxy(table, {
      get(target, prop, receiver) {
        if (prop === "put") {
          return async (key: TupleKey, value: JsonValue, opts?: PutCondition) => {
            // Simulate server committing mutation before the RPC response is dropped.
            await target.put(key, value, opts);
            if (failNextPut) {
              failNextPut = false;
              throw new Error("simulated dropped RPC response after put commit");
            }
            return { swapped: true, value, version: LamportVersion.parse(1) };
          };
        }
        if (prop === "rm") {
          return async (key: TupleKey) => {
            await target.rm(key);
            if (failNextRm) {
              failNextRm = false;
              throw new Error("simulated dropped RPC response after rm commit");
            }
            return { deleted: true, version: LamportVersion.parse(2) };
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    const cached = new KeystoneReadCache(flakyTable, {
      namespace: "flaky",
      ttlMs: 30_000,
      l1,
      l2,
      now: () => 1_000,
    });

    const key: TupleKey = ["doc", "alpha"];
    await table.put(key, { rev: 1 });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { rev: 1 } });
    expect(l1.size).toBe(1);
    expect(l2.size).toBe(1);

    // Uncertain put failure must still evict local L1+L2 so next read fetches rev:2.
    failNextPut = true;
    let putErr: unknown;
    try {
      await cached.put(key, { rev: 2 });
    } catch (err) {
      putErr = err;
    }
    expect(putErr).toBeInstanceOf(Error);
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);
    expect(await cached.get(key)).toMatchObject({ found: true, value: { rev: 2 } });

    // Uncertain rm failure must still evict local L1+L2 so next read sees absence.
    failNextRm = true;
    let rmErr: unknown;
    try {
      await cached.rm(key);
    } catch (err) {
      rmErr = err;
    }
    expect(rmErr).toBeInstanceOf(Error);
    expect(l1.size).toBe(0);
    expect(l2.size).toBe(0);
    expect(await cached.get(key)).toEqual({ found: false, value: undefined });
  });
});
