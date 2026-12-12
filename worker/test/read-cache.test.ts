import { env } from "cloudflare:test";
import { KeystoneReadCache, WorkersCacheStore } from "@keystonedb/client";
import { OrderedTerm, type JsonObject, type JsonValue, type TupleKey } from "@keystonedb/shared";
import { expect, it } from "vite-plus/test";

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isReadyRecord(value: JsonValue): boolean {
  return isJsonObject(value) && value["status"] === "ready";
}

it("WorkersCacheStore (caches.default) over env.KEYSTONE.open enforces negative-not-cached, shouldCache, SWR, and local eviction", async () => {
  const keystone = env.KEYSTONE;
  expect(keystone).toBeDefined();
  if (keystone === undefined) return;

  const namespace = "workerd-read-cache-records";
  const l2 = new WorkersCacheStore();
  let nowMs = 10_000;
  const pendingSwr: Promise<unknown>[] = [];

  using rawTable = keystone.open(namespace);
  const cached = new KeystoneReadCache(rawTable, {
    namespace,
    ttlMs: 5_000,
    staleAfterMs: 2_000,
    shouldCache: isReadyRecord,
    l1MaxEntries: 0,
    l2,
    waitUntil: (promise) => {
      pendingSwr.push(promise);
    },
    now: () => nowMs,
  });

  const key: TupleKey = ["artifact", "acct-1", "repo-hot"];
  const cacheKey = `${encodeURIComponent(namespace)}/${OrderedTerm.encode(key).toHex()}`;
  const cacheUrl = l2.urlForKey(cacheKey);

  // 1. Negative lookup is never written to caches.default.
  expect(await cached.get(key)).toEqual({ found: false, value: undefined });
  expect(await caches.default.match(cacheUrl)).toBeUndefined();

  // 2. Uncacheable state ("pending") is returned live and never cached in caches.default.
  await cached.put(key, { status: "pending", rev: 1 });
  expect(await cached.get(key)).toMatchObject({
    found: true,
    value: { status: "pending", rev: 1 },
  });
  expect(await caches.default.match(cacheUrl)).toBeUndefined();

  // 3. Cacheable state ("ready") populates caches.default on read-through miss.
  await cached.put(key, { status: "ready", rev: 2 });
  expect(await cached.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 2 } });
  const storedResponse = await caches.default.match(cacheUrl);
  expect(storedResponse).toBeDefined();
  expect(storedResponse?.status).toBe(200);

  // 4. Remote write bypasses local cache; fresh hit serves rev: 2 from caches.default.
  await rawTable.put(key, { status: "ready", rev: 3 });
  nowMs = 11_000;
  expect(await cached.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 2 } });
  expect(pendingSwr.length).toBe(0);

  // 5. Past staleAfterMs (age 2500 >= 2000, < 5000): serves rev: 2 and refreshes caches.default via waitUntil.
  nowMs = 12_500;
  expect(await cached.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 2 } });
  expect(pendingSwr.length).toBe(1);
  await Promise.all(pendingSwr.splice(0));

  // Subsequent read serves refreshed rev: 3 directly from caches.default.
  await rawTable.put(key, { status: "ready", rev: 99 });
  expect(await cached.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 3 } });

  // 6. Local put evicts caches.default immediately (same-colo RYW).
  await cached.put(key, { status: "ready", rev: 4 });
  expect(await caches.default.match(cacheUrl)).toBeUndefined();
  expect(await cached.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 4 } });
  expect(await caches.default.match(cacheUrl)).toBeDefined();

  // 7. scan passes straight through to env.KEYSTONE.open without caching.
  const scanPage = await cached.scan(["artifact", "acct-1"], { limit: 10 });
  expect(scanPage.entries).toEqual([{ key, value: { status: "ready", rev: 4 } }]);
  expect(scanPage.cursor).toBeNull();

  // 8. Local rm evicts caches.default immediately (same-colo RYD).
  expect(await cached.rm(key)).toMatchObject({
    deleted: true,
    previous: { status: "ready", rev: 4 },
  });
  expect(await caches.default.match(cacheUrl)).toBeUndefined();
  expect(await cached.get(key)).toEqual({ found: false, value: undefined });
});

it("KeystoneReadCache supports combined L1 + L2 (caches.default) and Symbol.dispose over env.KEYSTONE.open", async () => {
  const keystone = env.KEYSTONE;
  expect(keystone).toBeDefined();
  if (keystone === undefined) return;

  const namespace = "workerd-read-cache-l1-l2";
  const key: TupleKey = ["user", 7n];

  {
    using cached = new KeystoneReadCache(keystone.open(namespace), {
      namespace,
      ttlMs: 5_000,
      l1MaxEntries: 16,
      l2: new WorkersCacheStore(),
    });

    await cached.put(key, { name: "Grace" });
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Grace" } });
    // Second read hits L1; third read after invalidate hits L2? invalidate evicts both L1+L2.
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Grace" } });
    await cached.invalidate(key);
    expect(await cached.get(key)).toMatchObject({ found: true, value: { name: "Grace" } });
  }

  // Fresh handle with empty L1 hits L2 (caches.default) populated by the first isolate handle.
  using secondHandle = new KeystoneReadCache(keystone.open(namespace), {
    namespace,
    ttlMs: 5_000,
    l1MaxEntries: 16,
    l2: new WorkersCacheStore(),
  });
  expect(await secondHandle.get(key)).toMatchObject({ found: true, value: { name: "Grace" } });
});
