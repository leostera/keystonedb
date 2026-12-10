---
title: B-link Splits & Routing
description: How KeystoneDB splits hot or large Durable Object shards live using Lehman-Yao B-link pointers, write-freeze cutover, and monotonic routing.
---

KeystoneDB scales a single table past the storage and throughput limits of one Durable Object by splitting shards online using a **Lehman-Yao B-link protocol**.

## Split Triggers & Split-Point Selection

Every `KeystoneShardDO` tracks two live metrics:

1. **Logical KV bytes (`kvBytes`):** Maintained incrementally in `shard_meta` across every `put`, overwrite, `rm`, and `split` — avoiding SQLite freelist high-water-mark bugs where `databaseSize` stays elevated after deletes or splits.
   - When `kvBytes >= splitBytes` (default 512 MiB), the shard schedules a **size split** using `pickByteMedianSplitKey()`, which finds the exact byte-weighted median key (and never selects row 0 as `mid` even if row 0 is disproportionately large).
   - When `kvBytes >= maxBytes` (default 1 GiB), new growing writes return `OVERLOADED: SHARD_SIZE_LIMIT` until the split completes.
2. **Request rate (`ShardLoadTracker`):** Tracks a sliding RPS window (default 10 s with immediate 1 s burst flood detection) plus a reservoir sample of recent keys.
   - When `rps >= maxRps` (default 800 RPS), the shard schedules an **RPS split** using `pickHotKeySplitPoint()`, which splits skewed traffic or isolates a >50% hot key onto its own shard.

Splits are deduplicated per `split_epoch` and gated by `splitCooldownMs` (default 30 s) so a shard cannot thrash while traffic shifts.

## The 3-Phase Live Split Protocol

Assume left shard `S` currently owns `[lo, hi)` and selects a split point `mid` where `lo < mid < hi` (with a fresh sibling shard ID `R`):

### Phase 1 — `beginSplit(R, mid)` (Write-Freeze on `S`)

In a single SQLite transaction on `S`:

- Validates `status === "active"`, `lo < mid`, and (`hi === null || mid < hi`).
- Persists split intent `(rightShardId = R, splitKey = mid)` and transitions `status` from `"active"` → `"splitting"`.
- **Reads remain live** (`get`, `scanPage`, `countRange` continue serving `[lo, hi)` uninterrupted).
- **Writes to `[mid, hi)`** return `OVERLOADED: SPLIT_IN_PROGRESS` (client retries with jittered backoff).
- Builds a `SplitCopyPayload` containing:
  - All KV rows with `k >= mid`
  - All `keystone_outbox` rows with `k >= mid`
  - `version_clock`, `tableName`, `jurisdiction`, `lo = mid`, `hi = S.hi`, and `rightShardId = S.rightShardId`

### Phase 2 — `applySplitCopy(payload)` (Idempotent Copy on `R`)

`S` transfers the payload to `R` (either logically via RPC or via verbatim SQLite snapshot + `settleSnapshot` with Durability internal alarm tables stripped so `R` never inherits `S`'s pending split call):

- `R` checks `status`. If `R` is uninitialized, it atomically inserts all rows, initializes `shard_meta` with `[mid, S.hi)`, `rightShardId = S.rightShardId`, `jurisdiction = payload.jurisdiction`, and marks itself `"active"`.
- Because `applySplitCopy` is strictly idempotent on duplicate delivery — and rejects late/stale copies once `R` is already active — retries after network timeouts are always safe.
- Crucially, **`KeystoneShardDO` never lazily calls `initRoot()` on non-root shards**, preventing an untouched sibling from masquerading as an already-initialized shard.

### Phase 3 — `commitSplit()` (Atomic Cutover on `S`)

Once `R` acknowledges `applySplitCopy`, `S` runs a single SQLite transaction:

- Deletes all KV and outbox rows with `k >= mid` and recomputes exact `kvBytes`.
- Sets `S.hi = mid`, `S.rightShardId = R`, `S.splitEpoch += 1`, `S.status = "active"`.
- Emits a `SplitNotice { splitKey: mid, rightShardId: R, leftShardId: S, splitEpoch }` asynchronously to `KeystoneRouterDO`.

If `applySplitCopy` fails before commit (for example, `R` is unreachable), `S` runs `abortSplit()`, which clears the pending intent and unfreezes writes cleanly with zero data loss.

## Stale-Cache Self-Healing (`MOVED` & Monotonic Router)

Because split boundaries are **strictly monotonic** (a key that moves right never moves back left):

1. Any caller holding a stale route to `S` for a key `k >= mid` receives `MOVED { rightShardId: R, splitKey: mid }`.
2. `KeystoneClient` immediately inserts `(mid → R)` into its isolate `IsolateRouteCache` and follows the link to `R`.
3. After **2 `MOVED` hops** in a single operation (e.g., a cold isolate reading a table that has already split 200 times), `KeystoneClient` coalesces onto a single in-flight `router.snapshot()` RPC to jump straight to the right shard in O(1) hops.
4. `IsolateRouteCache` tracks a monotonic eviction epoch so a `cache.evict()` racing with an in-flight `router.snapshot()` never resurrects stale pre-eviction routes.
