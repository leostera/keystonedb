---
title: Formal Verification
description: How KeystoneDB verifies distributed splits, routing, reverse scans, outbox indexes, read caches, and Dekker fences in Spock, Z3, and vitest-spock traces.
---

Distributed splitting bugs rarely show up in happy-path unit tests — they appear when a split aborts mid-copy, a router notice arrives out of order after an isolate cache eviction, or an in-flight SWR refresh races with a local delete.

Every core distributed protocol in KeystoneDB is verified across **three concentric layers**:

1. **Bounded model checking + Unbounded Z3 proofs** ([Spock](https://github.com/leostera/spock) `0.16.0` + Z3)
2. **Deliberate mutation counterexamples** (`bug_*` models proving every invariant actually catches real protocol flaws)
3. **Runtime trace conformance** (`vitest-spock` replaying real TypeScript + SQLite execution traces directly against the Spock state machines)

## Specification Suite

All specs live in [`spec/`](https://github.com/leostera/keystonedb/tree/main/spec) and run on every commit in GitHub Actions CI:

| Spec File | Protocols & Invariants Verified |
| --- | --- |
| `spec/keystone-shard.spock` | Single-key linearizability, CAS `put`/`rm`, 3-phase Lehman-Yao B-link splits, write-freeze safety, idempotent/late `applySplitCopy`, split abort recovery, forward (`asc`) & reverse (`desc`) split-safe scans, exact prefix `count()`. |
| `spec/keystone-router.spock` | Monotonic split boundary table, out-of-order & duplicate `SplitNotice` convergence, isolate cache eviction & refresh epoch safety, monotonic `(epoch, seq)` shard stats aggregation. |
| `spec/keystone-index.spock` | Split-safe `keystone_outbox` partitioning, Lamport `version_clock` monotonicity across splits, out-of-order index replay convergence, apply-before-ack safety, bounded outbox backpressure, and online `building → ready` backfill fencing. |
| `spec/keystone-read-cache.spock` | Multi-colo L1/L2 SWR read cache: zero negative caching, immediate same-colo RYW/RYD eviction, and epoch-fenced SWR refresh preventing stale resurrection. |
| `spec/keystone-dekker-fence.spock` | Lock-free Dekker + generation fencing for cross-table namespace deletion without 2PC — guaranteeing no orphaned live child survives a completed namespace delete. |
| `spec/keystone-ttl.spock` | Per-key TTL & lease semantics: monotonic shard clocks, lazy expiry across reads/scans/counts/CAS, batched alarm reaping, exact `kvBytes` accounting, and split-safe right-shard alarm arming. |
| `spec/keystone-watch.spock` | Split-safe Hibernatable WebSocket notifications: full handshake readiness, FIFO split barriers carrying `R`'s `beginSplit` clock (`rightInitVersion`), per-key monotonic delivery, and bounded watch-log compaction fencing (`resync_required`). |

## Verification Totals

- **48 Spock models** checked exhaustively (up to 500,000 distinct states per model)
- **2,251 unbounded Z3 inductive proofs** verified automatically
- **29 `bug_*` mutation models** deliberately breaking protocol guards and confirmed rejected with counterexamples
- **10 `vitest-spock` runtime conformance traces** driving the real `KeystoneShardCore`, `KeystoneRouterCore`, `KeystoneClient`, `KeystoneIndexedTable`, `KeystoneReadCache`, TTL reaper, and `KeystoneWatchStream` over real SQLite

## Running Verification Locally

```sh
# 1. Check all 48 Spock models + 2,251 unbounded Z3 proofs
bun run specs

# 2. Run all 10 vitest-spock runtime trace conformance tests
bun run traces

# 3. Run all 115 unit, property-based (fast-check), and workerd tests
bun run test
```
