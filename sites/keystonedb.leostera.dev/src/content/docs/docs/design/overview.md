---
title: Architecture Overview
description: Component topology, Durable Object roles, request routing lifecycle, and isolate caching in KeystoneDB.
---

KeystoneDB separates **storage**, **routing metadata**, **asynchronous outbox draining**, and **stateless client routing** into four crisp components with strict single responsibilities.

## Topology

```text
Caller Worker
  │  using db = env.KEYSTONE.open("acme", { jurisdiction: "eu" })
  ▼
Keystone (WorkerEntrypoint · Workers RPC)
  │  owns bounded TableRouteCacheRegistry (isolate LRU)
  ▼
KeystoneClient (stateless per-request router + retry/backoff)
  ├── fast path (1 RPC) ────────────────────────▶ KeystoneShardDO  [shard-0, shard-1, …]
  │     ▲                                              │  SQLite B-tree (kv + keystone_outbox)
  │     └── MOVED(rightShardId, splitKey) ─────────────┤  Lehman-Yao right-sibling pointer
  │                                                    │
  ├── cold / multi-hop refresh ─────────────────▶ KeystoneRouterDO (1 per table)
  │                                                    │  monotonic route table + cached shard stats
  │                                                    ▲
  └────────────────────────── async split notices ─────┘

KeystoneOutboxDrainerDO (1 per table, alarm-driven)
  └── drains keystone_outbox → applies fenced mutations to secondary index tables
```

## Components

### 1. `Keystone` & `KeystoneTable` (`packages/server/src/service.ts`)

The `WorkerEntrypoint` exposed over Workers RPC. Calling `env.KEYSTONE.open(tableName, { jurisdiction })` returns a disposable `KeystoneTable` (`RpcTarget`) bound to:

- A validated `TableName` and optional `Jurisdiction` (`"eu"` | `"fedramp"`).
- A per-isolate `IsolateRouteCache` fetched from the global bounded `TableRouteCacheRegistry` (`ISOLATE_CACHES`, default LRU cap 1,024 tables), keyed by `(jurisdiction, tableName)` so global and EU tables with the same name never share cache entries.

### 2. `KeystoneShardDO` & `KeystoneShardCore` (`shard-do.ts` / `shard-core.ts`)

Each shard is a SQLite-backed Durable Object owning a half-open lexicographic byte interval `[lo, hi)` (where `hi = null` means `+∞` for the rightmost shard).

- **`KeystoneShardCore`** holds 100% of the pure synchronous SQLite logic (KV reads/writes, CAS, scan pagination, exact prefix counts, split preparation/copy/commit, outbox writes, byte accounting). Because it depends only on `KeystoneSqlStorage` + `KeystoneTransactionHost`, it runs identically inside workerd DOs, Bun unit tests, and Spock trace verification harnesses.
- **`KeystoneShardDO`** wraps `KeystoneShardCore` with Durable Objects alarms (`durability`), `ShardLoadTracker` (RPS & hot-key sampling), background split execution, stats reporting to `KeystoneRouterDO`, and outbox drainer wakeups.

### 3. `KeystoneRouterDO` & `KeystoneRouterCore` (`router-do.ts` / `router-core.ts`)

One lightweight Durable Object per table that stores two things:

1. **Monotonic split boundaries:** `routes(split_key BLOB PRIMARY KEY, shard_id TEXT)`. Splits are strictly monotonic (boundaries are only added, never deleted), so out-of-order or duplicate `SplitNotice` deliveries are idempotent and converge to the exact same routing map.
2. **Cached shard stats (`shard_stats`):** Each shard pushes monotonic `(epoch, seq)` stats reports (`kvBytes`, `keyCount`, `rps`), enabling `db.stats()` to answer in **1 RPC** without fanning out across every shard.

Crucially, **`KeystoneRouterDO` is never on the write commit critical path.** Even if the router is temporarily unreachable, clients fall back to `shard-0` and chase Lehman-Yao `MOVED` pointers directly to the owning shard.

### 4. `KeystoneOutboxDrainerDO` (`drainer-do.ts`)

A generation-coalesced, alarm-driven Durable Object that wakes up when shards append to `keystone_outbox`, drains pending mutations in order, applies them to secondary index tables using apply-before-ack discipline, and sleeps at $0 idle compute when the outbox is empty.

### 5. `KeystoneClient` & `IsolateRouteCache` (`packages/client/src/`)

Runs inside the caller isolate:

- **Warm fast path (1 RPC):** Looks up the owning shard in `IsolateRouteCache` via binary search and sends the RPC straight to `KeystoneShardDO`.
- **Stale cache self-healing:** If a shard has split since the cache was populated, the shard returns `MOVED { rightShardId, splitKey }`. The client immediately inserts `(splitKey → rightShardId)` into the isolate cache and retries on `rightShardId`.
- **Coalesced router refresh:** After 2 `MOVED` hops in a single operation, concurrent clients in the same isolate coalesce onto a single in-flight `router.snapshot()` RPC (guarded by a cache eviction epoch so a concurrent `evict()` can never resurrect stale routes).
- **Backpressure retry:** Retries transient `OVERLOADED` responses (split freeze, runtime overload) with jittered exponential backoff up to `maxRetries` without confusing retries with routing hops.
