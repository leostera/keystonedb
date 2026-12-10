---
title: Edge Read Caching
description: KeystoneReadCache (L1 isolate LRU + Cache API L2 SWR) and the empirical Cloudflare Workers Cache playbook for up to 76k RPS reads.
---

KeystoneDB point reads hit the owning Durable Object directly by default for **strict linearizability**. For hot read-mostly keys, KeystoneDB gives you two complementary edge caching layers — backed by empirical production measurements on Cloudflare's edge.

## Option 1 — `KeystoneReadCache` (`@keystonedb/client`)

`KeystoneReadCache` wraps any KeystoneDB table handle with a bounded **isolate L1 LRU** and an optional **L2 store** (`WorkersCacheStore` backed by `caches.default`, or `MemoryReadCacheStore` for tests):

```ts
import { KeystoneReadCache, WorkersCacheStore } from "keystonedb/client";

const cached = new KeystoneReadCache(env.KEYSTONE.open("config"), {
  l2: new WorkersCacheStore({
    cache: caches.default,
    origin: "https://cache.internal",
  }),
  ttlMs: 30_000,
  l1MaxEntries: 1_024,
  waitUntil: (p) => ctx.waitUntil(p),
  // Optional: only cache finalized/ready records
  shouldCache: (val) => val?.status === "ready",
});

const item = await cached.get(["repo", "keystonedb"]);
```

### Formal Invariants (`spec/keystone-read-cache.spock`)

`KeystoneReadCache` enforces three verified invariants:

1. **No negative caching:** Missing lookups (`found: false`) are never cached, so newly created keys are immediately visible on every colo.
2. **Immediate same-colo RYW & RYD:** Calling `cached.put(...)` or `cached.rm(...)` immediately evicts both L1 and L2 locally before returning.
3. **Race-safe SWR refresh:** Background `stale-while-revalidate` refreshes carry a per-key mutation epoch; an in-flight refresh that raced with a local `put` or `rm` can never resurrect a stale value.

`scan()` passes straight through to the underlying table without caching, and `[Symbol.dispose]()` forwards cleanly to the wrapped RPC handle.

## Option 2 — HTTP Workers Cache Playbook

When serving hot keys over an HTTP Worker with Cloudflare's built-in Workers Cache (`cache: { enabled: true }`), edge colos automatically coalesce revalidations per colo. Choose your `Cache-Control` policy based on your freshness requirement:

| Workload | Recommended Policy | Measured Edge Throughput | E2E p50 | Live DO Offload | Staleness Under Writes |
| --- | --- | --- | --- | --- | --- |
| **Immutable once ready** (rare deletes) | `max-age=60, stale-while-revalidate=300` + `ctx.cache.purge` on delete | **76,279 RPS** @ 1,024c | **6.3 ms** | **100%** (0 DO RPS) | 2.60% (with purge) |
| **Mutable hot keys** (can tolerate ~300 ms lag) | `max-age=0, stale-while-revalidate=300` | **10,155 RPS** @ 1,024c | **31.6 ms** | **99.8%** (22 DO RPS) | **0.58%** (zero purges!) |
| **Same-colo RYW + Worker RPC** | `KeystoneReadCache` (L1 + L2 SWR) | **12,404 RPS** @ 512c | **22.4 ms** | **99.2%** (99 DO RPS) | Bounded by `ttlMs` |
| **Zero stale reads + high offload** | `max-age=0` + `ETag` (`304 Not Modified`) | **1,117 RPS** @ 256c | **141 ms** | **98.2%** (20 DO RPS) | **0.00%** (`0 / 1,890`) |
| **Strict linearizability / CAS / fences** | `no-store` (direct to DO) | **1,668 RPS** @ 256c | **112 ms** | 0% (direct) | **0.00%** |

> **Key empirical takeaway:** For mutable hot keys, `max-age=0, stale-while-revalidate=300` is **4.5× fresher** than `max-age=60 + purge` (`0.58%` vs `2.60%` stale), requires **zero purge calls**, and still offloads **99.8%** of traffic away from the Durable Object.
