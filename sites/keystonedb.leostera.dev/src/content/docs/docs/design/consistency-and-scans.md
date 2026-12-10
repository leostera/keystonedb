---
title: Consistency, Scans & Fences
description: Linearizability guarantees, atomic CAS on put and rm, split-safe forward and reverse scans, exact prefix counts, and Dekker namespace deletion fences.
---

## Point Operation Linearizability

Every key `k` has **at most one authoritative active shard** at any instant in time. All single-key operations execute inside an atomic SQLite transaction on that owning shard:

- **`get(key)`:** Strongly consistent read of the latest committed value.
- **`put(key, value)`:** Unconditional upsert; returns `{ written, swapped, previous }`.
- **`put(key, value, { ifAbsent: true })`:** Succeeds if and only if `key` does not exist.
- **`put(key, value, { expected })`:** Succeeds if and only if `key` exists and its canonical encoded bytes match `EncodedValue.encode(expected)`.
- **`rm(key)` / `rm(key, { expected })`:** Unconditional or atomic compare-and-swap delete.

Because writes freeze on `[mid, hi)` during Phase 1 of a split and only resume on `R` after `commitSplit()` narrows `S.hi = mid`, **no two shards can ever accept concurrent writes for the same key**.

## Split-Safe Forward & Reverse Scans

### Forward Scan (`direction: "asc"`)

Given `[start, end)` and `limit`:

1. `KeystoneClient` routes `start` to its owning shard `S` and calls `scanPage(cursor, end, limit)`.
2. `S` returns up to `limit` rows strictly inside `[cursor, min(end, S.hi))`, plus `nextCursor` and `nextShardId = S.rightShardId`.
3. If the page filled fewer than `limit` rows and `S.hi < end`, the client advances `cursor = S.hi` and hops directly to `S.rightShardId` via the Lehman-Yao link — even if `S` split concurrently mid-scan.
4. Once `limit` rows are collected (or the range ends), the client returns an opaque `ScanCursor` encoding `(nextStart, end, "asc")` so the caller can resume safely across any future splits.

### Reverse Scan (`direction: "desc"`) via Lehman-Yao Right-Chase

Reverse scanning a B-link tree is famously subtle: unlike forward scans, shards only carry **right-sibling links**, not left-sibling links, and a predecessor shard can split right after you look it up.

KeystoneDB solves this cleanly without left-pointers or distributed locks:

1. Start at the shard owning `end` (or the rightmost shard if `end` is unbounded).
2. If the cached shard has split since lookup (`S.hi !== null && S.hi < end`), **right-chase** along `S.rightShardId` until reaching the shard whose `[lo, hi)` actually covers the right edge of the remaining interval!
3. Scan up to `limit` rows in descending order inside `[max(start, S.lo), min(end, S.hi))`.
4. To step left to the predecessor shard, look up the predecessor boundary `prevEnd = S.lo` in `IsolateRouteCache` (refreshing from `KeystoneRouterDO` after 2 `MOVED` hops), and **right-chase again** until `candidate.hi === S.lo`.

This guarantees **exact descending order with zero missed keys and zero duplicates**, even under concurrent cascading splits, writes, deletes, and isolate cache evictions — formally proved in `spec/keystone-shard.spock` and fuzz-tested with `fast-check`.

## Exact Prefix Count (`count(prefix)`)

`db.count(prefix)` walks the exact half-open byte interval `prefixRange(prefix)` across all covering shards using `COUNT(*)` inside each shard's B-tree index (never shipping row values over RPC) and sums the shard sub-counts atomically along Lehman-Yao links.

## Namespace Deletion Without 2PC (Dekker + Generation Fencing)

When deleting an entire namespace/tenant while concurrent requests may still be creating child resources across separate tables, two-phase commit is unnecessary. KeystoneDB models and verifies a **lock-free Dekker + generation fence** (`spec/keystone-dekker-fence.spock`):

1. **Deletion path:** Atomically CAS the namespace status from `"active"` → `"deleting"` (bumping generation `g`), then scan and delete child resources in the tenant table.
2. **Creation path:** Atomically insert the child resource tagged with generation `g`, then re-read the namespace record. If the namespace is no longer `"active"` at generation `g`, roll back the child via CAS `rm` and reject the create.

Because both paths write first and read the other side second (Dekker's mutual exclusion invariant), a namespace can never finish deleting while an orphaned live child resource survives.
