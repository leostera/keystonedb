# Changelog

All notable changes to **KeystoneDB** (`keystonedb`, `@keystonedb/shared`, `@keystonedb/client`, `@keystonedb/server`) are documented here, along with step-by-step upgrade instructions for every release.

Before `1.0.0`, minor releases (`0.x.0`) may include breaking API cleanups; patch releases (`0.x.y`) are strictly backwards-compatible.

---

## [0.4.0] - 2026-12-12

### Highlights

- **Round 7 Correctness Hardening (Colocated Splits, ABA Safety & Outbox Backpressure)**:
  - **Eliminated permanent auto-split lockout on colocated shards**: Added O(1) `hasMultipleColocationGroups()` / `soleColocationGroup()` (2 B-tree seeks) plus a RAM `knownSingleGroup` guard on `KeystoneShardDO` so oversized single-group shards skip no-op `scheduleSplit()` calls completely (0 `durability_calls` writes, 0 `DuplicateDurableCallError` throws), and advance `split_epoch` on any completed no-op durable split so future auto-splits are never locked out once a 2nd group arrives.
  - **Eliminated Lamport `version` regression / ABA violation on `rm()` + DO eviction**: Enforced `DurableClockInv` across `rm()` and `tx()` so deleting a row flushes `keystone_meta.version_clock` whenever no `watch_log` or `outbox` entry durably recorded the clock, while keeping hot `put()` and `put`-ending `tx()` strictly 1-page (0 `keystone_meta` writes on buffered writes #2..#255).
  - **Protected uninitialized child shards & unsettled snapshots**: `ensureRootIfUnused()` no longer calls `setColocationDepth()` on non-root `unused` shards or unsettled snapshot clones (returning `RETRY` with 0 SQLite writes).
  - **Fixed `tx()` Phase 2 `maxOutboxRows` pre-check**: Pre-scans `anyOutboxRequested` across all ops and counts `rm` outbox entries strictly against live rows so `maxOutboxRows` is never bypassed.
  - **Strict predicate validation & top-level `recordOutbox` on `tx()`**: `KeystoneClient.tx()` rejects ambiguous multi-predicate checks (`RangeError`), supports top-level `recordOutbox?: boolean` on `TxRequest`, and `rm()` rejects ambiguous `ifExists + expectedVersion`. `KeystoneReadCache.tx()` deduplicates mutated keys and evicts on uncertain transport failures.
- **Performance & SRS Cost-to-Serve Optimizations**:
  - **~60–67% fewer SQLite reads in `tx()`**: Shared a single per-transaction row cache across Phase 1 (checks), Phase 2 (overload pre-checks), and Phase 3 (apply) so every distinct key is `SELECT`ed from `keystone_kv` at most once.
  - **Zero-decode `OrderedTerm.prefixOfDepth()`**: Added `sliceTuplePrefixBytes()` walking self-delimiting wire tags directly in bytes with zero tuple decoding or re-encoding (verified against `encodeTuple(decodeTuple(b).slice(0, d))` across 1,000 randomized nested tuples).
  - **Zero-SQLite warm `KeystoneRouterDO`**: Cached `colocationDepth` in RAM on `KeystoneRouterDO` so warm `lookup()`, `snapshot()`, and `stats()` perform 0 SQLite queries.
  - Added SRS cost regression test verifying 50 consecutive hot `tx()` commits with 0 watchers perform 0 `keystone_meta` writes and 0 `keystone_watch_log` writes.
- **Formal Verification**:
  - Extended `spec/keystone-colocated-tx.spock` with `rm_key`, `evict_shard`, and negative model `bug_rm_eviction_regresses_version` (5/5 models passing).
  - Extended `lean/KeystoneCoreProofs.lean` with `DurableClockRecovery` proofs (`put_preserves_durable_clock`, `rm_flush_preserves_durable_clock`, `evict_recovery_no_aba`, 0 `sorry`s).

### Upgrade Instructions (`0.3.0` → `0.4.0`)

1. **Bump packages in your KeystoneDB Worker and caller Workers**:
   ```sh
   bun add keystonedb@^0.4.0
   # or if using granular packages:
   bun add @keystonedb/shared@^0.4.0 @keystonedb/client@^0.4.0 @keystonedb/server@^0.4.0
   ```
2. **Deploy your KeystoneDB Worker first, then your caller Workers**:
   ```sh
   bun run deploy
   ```
   - **Drop-in backwards-compatible upgrade**: Zero new SQLite migrations and zero wire-protocol breaking changes from `0.3.0`.

---

## [0.3.0] - 2026-12-12

### Highlights

- **Colocated Multi-Key Atomic Transactions (`tx()`)**:
  - Added `db.tx({ group?, checks?, ops?, recordOutbox? })` for strictly `O(1)` single-shard point-key transactions (up to 64 checks and 64 ops) executing inside a single SQLite `transactionSync` with 1 RTT and 1 SRS quorum.
  - Supports `ifAbsent`, `ifExists`, `expected` (canonical JSON), and `expectedVersion` preconditions, plus `put` (with `ttlMs` / `expiresAtMs`) and `rm` mutations.
  - On conflict, returns `{ committed: false, conflict: { checkIndex, key, found, value?, version?, expiresAtMs? } }` in the same round trip so callers never need a follow-up `get()`.
  - On commit, returns `{ committed: true, version, versions }` with strictly increasing per-op Lamport versions emitted to `keystone_watch_log` and `keystone_outbox`, plus one coalesced TTL alarm arm.
- **Immutable Table-Level `colocationDepth`**:
  - Pass `{ colocationDepth: number }` (`1..64`) when opening a table to guarantee that every key sharing a depth-`d` tuple prefix stays on the same shard forever.
  - `pickByteMedianSplitKey()`, `pickMedianSplitKey()`, `pickHotKeySplitPoint()`, and `beginSplit()` align every split point to a depth-`d` prefix boundary, refusing unaligned midpoints and single-group splits (up to the 1 GB per-shard ceiling).
  - Persisted immutably in `keystone_router_meta` and `keystone_meta` (propagated across splits via `SplitCopyPayload` and verbatim SQLite snapshots); mismatches throw `KeystoneColocationError`.
- **Per-Row Lamport `version` & ABA-Safe `expectedVersion` CAS**:
  - `keystone_kv` now stores an 8-byte `version` column (zero extra write pages on hot `put()`).
  - `get(key)` returns `{ found: true, value, version, expiresAtMs? }` (preserved across `KeystoneReadCache` L1/L2 hits).
  - `put()`, `batchPut()`, `rm()`, and `tx()` support `expectedVersion` CAS with lazy TTL expiry enforcement (expired rows never match `expectedVersion`).
- **SRS Cost-to-Serve Optimizations & Core Correctness Hardening**:
  - 1-page hot `put()`/`rm()` via RAM-buffered `keystone_meta` + cold-wake `kv_bytes` recovery, gated `keystone_watch_log` with 64-row lazy batch trim, RAM-only `KeystoneRouterDO` stats, coalesced `batchPut()`, and zero-write cold read wakes.
  - Hardened watch split handoff (cross-shard Lamport clock fence on reconnect), duplicate-key ordering in `batchPut()`, and crash/overtake recovery in `KeystoneIndexedTable`.
- **Formal Verification**:
  - Added `spec/keystone-colocated-tx.spock` (4 models: colocation, no half-frozen groups, atomic `tx()`, monotonic versions, lazy-expiry `expectedVersion` CAS + 3 `bug_*` counterexamples).
  - Extended `lean/KeystoneCoreProofs.lean` with machine-checked Lean 4 proofs for depth-`d` prefix-aligned split preservation and `tx()` atomicity / clock monotonicity (0 `sorry`s).

### Upgrade Instructions (`0.2.0` → `0.3.0`)

1. **Bump packages in your KeystoneDB Worker and caller Workers**:
   ```sh
   bun add keystonedb@^0.3.0
   # or if using granular packages:
   bun add @keystonedb/shared@^0.3.0 @keystonedb/client@^0.3.0 @keystonedb/server@^0.3.0
   ```
2. **Deploy your KeystoneDB Worker first, then your caller Workers**:
   ```sh
   bun run deploy
   ```
   - **SQLite migrations are automatic and backwards-compatible**: Durable Object migrations `0010`–`0012` (`kv_bytes_dirty`, `keystone_kv.version`, `colocation_depth`) and router migration `0005` (`colocation_depth`) apply idempotently on first wake via `DurabilityMigrations`.
   - Existing rows receive `version = 0` until next written; `get()` now includes `version: number` on found results.
   - `colocationDepth` is optional and defaults to unset (standard unrestricted splits). Once set on a table, it is immutable.

---

## [0.2.0] - 2026-12-11

### Highlights

- **Self-hosted CLI & Cloudflare config helpers (`bunx keystonedb create`)**:
  - Added `keystonedb create <dir> [--name <worker-name>]` to scaffold a private, immediately deployable KeystoneDB Worker (`workersDev: false`, `previewUrls: false`) that your Workers bind directly by name.
  - Added `keystonedb/cloudflare` exporting Node-safe `keystone()` and `devInstance()` helpers for `cloudflare.config.ts` and local `cf dev` / Vitest sessions.
  - Added `keystonedb changelog [version]` to view release notes and upgrade steps right from the CLI.
- **Per-Key TTL & Leases**:
  - `put(key, value, { ttlMs | expiresAtMs })` with client-resolved deadlines (so retries never extend leases), monotonic per-shard clocks (`effectiveNowMs()`), lazy expiry across `get`, `scan`, `count`, `rm`, and CAS predicates, and multiplexed `DurabilityAlarms<"reapTtl">` background reaping.
  - Expired rows emit `"expire"` events to both `keystone_outbox` (removing expired secondary index rows) and `keystone_watch_log`, and right siblings automatically arm `reapTtl` alarms on shard splits.
  - `get(key)` now includes optional `expiresAtMs` when a TTL is set.
- **Split-Safe Live Watch (`subscribe()`) & `ShardWatchHub`**:
  - Added `db.subscribe(prefix, { includeInitial?, maxShards? })` returning a Workers RPC `KeystoneWatchHandle` (`RpcTarget`, iterable via `iterateWatch(sub)` and auto-disposed with `using`) over Cloudflare Hibernatable WebSockets; direct `KeystoneClient.subscribe()` also implements `AsyncIterable<WatchEvent>` (`await using`).
  - Added `ShardWatchHub` (`packages/server/src/watch-hub.ts`) with `O(depth)` in-memory prefix-bucket dispatch, one-time attachment serialization on upgrade (zero hot-path attachment I/O), lazy single `JSON.stringify()`, and zero-wake `setWebSocketAutoResponse("ping", "pong")`. Verified flat at **23 ms DO `put` p50** with **32,001 live sockets on a single shard** (`0 ms` write overhead).
  - FIFO split handoff broadcasts `R`'s exact `beginSplit` `versionClock` as `resumeVersion`, auto-prunes left sockets when `prefix >= splitKey`, and enforces a bounded watch-log compaction fence (`resync_required`).
- **Formal Verification**:
  - Added `spec/keystone-ttl.spock` (192 unbounded Z3 proofs + 3 `bug_*` models) and `spec/keystone-watch.spock` (6 models including 5 `bug_*` counterexamples).
  - Total suite: **48 Spock models**, **2,251 unbounded Z3 proofs**, **29 `bug_*` counterexamples**, **10 `vitest-spock` traces**, **124 tests**.

### Breaking Changes

- **Consolidated single options object on `put()` and `rm()`**:
  - `put(key, value, condition?, opts?)` → `put(key, value, { ifAbsent?, expected?, ttlMs?, expiresAtMs?, recordOutbox? })`
  - `rm(key, condition?, opts?)` → `rm(key, { ifExists?, expected?, recordOutbox? })`
  - Removed the separate 4th parameter on `put()` and 3rd parameter on `rm()`; pass `recordOutbox` inside the options object instead.

### Upgrade Instructions (`0.1.0` → `0.2.0`)

1. **Bump packages in your KeystoneDB Worker and any caller Workers**:
   ```sh
   bun add keystonedb@^0.2.0
   # or if using granular packages:
   bun add @keystonedb/shared@^0.2.0 @keystonedb/client@^0.2.0 @keystonedb/server@^0.2.0
   ```
2. **Update any 4-argument `put()` or 3-argument `rm()` calls** (only needed if you passed `recordOutbox` explicitly — standard 3-argument CAS calls like `put(k, v, { ifAbsent: true })` and `rm(k, { expected })` already match!):
   ```ts
   // Before (0.1.0)
   await db.put(["user", "alice"], doc, { ifAbsent: true }, { recordOutbox: true });
   await db.rm(["user", "alice"], { expected: doc }, { recordOutbox: true });

   // After (0.2.0)
   await db.put(["user", "alice"], doc, { ifAbsent: true, recordOutbox: true });
   await db.rm(["user", "alice"], { expected: doc, recordOutbox: true });
   ```
3. **Deploy your KeystoneDB Worker first, then your caller Workers**:
   ```sh
   bun run deploy
   ```
   - **SQLite migrations are automatic**: Durable Object migrations `0006`–`0009` (`expires_at_ms` column + partial index, `keystone_watch_log`, compaction fence metadata) apply idempotently on first shard wake via `DurabilityMigrations`. Zero downtime and zero manual SQL steps required.
   - **Optional cleanup**: If you hand-wrote a `wrangler.jsonc` / `cloudflare.config.ts` for your KeystoneDB Worker, you can optionally switch to `keystone()` from `keystonedb/cloudflare` — keep the **exact same Worker name** so all existing Durable Objects remain attached.

---

## [0.1.0] - 2026-12-10

### Highlights

- Initial public release of `keystonedb`, `@keystonedb/shared`, `@keystonedb/client`, and `@keystonedb/server`.
- Ordered composite tuple keys (`OrderedTerm`), canonical JSON values (`EncodedValue`), binary `ScanCursor` pagination (`asc` / `desc`), compare-and-swap `put`/`rm`, exact prefix `count`, and 1-RPC monotonic router `stats`.
- Online 3-phase Lehman-Yao B-link Durable Object shard splits with fail-closed jurisdiction propagation (`eu`, `fedramp`).
- Split-safe transactional outbox + declarative secondary indexes (`KeystoneIndexedTable`, `KeystoneOutboxDrainerDO`, trigram search) and L1/L2 SWR edge read cache (`KeystoneReadCache`).
- Rollback-safe `DurabilityMigrations` and 5 Spock specs (`37` models, `2,059` Z3 proofs).

### Upgrade Instructions

Initial release — follow the [Quick Start](https://keystonedb.leostera.dev/docs/get-started/quickstart/) to scaffold and deploy a fresh instance.
