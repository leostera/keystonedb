---
title: Changelog & Upgrades
description: Release notes and step-by-step upgrade instructions for every KeystoneDB version.
---

Before `1.0.0`, minor releases (`0.x.0`) may include breaking API cleanups while patch releases (`0.x.y`) are strictly backwards-compatible. You can also view release notes and upgrade steps directly in your terminal after upgrading:

```sh
bunx keystonedb changelog
# or inspect a specific version:
bunx keystonedb changelog 0.2.0
```

## v0.2.0 (2026-12-11)

### What's new

- **Self-hosted CLI & config helpers (`bunx keystonedb create`)**:
  - `bunx keystonedb create <dir> [--name <worker-name>]` scaffolds a self-contained, private KeystoneDB Worker (`workersDev: false`, `previewUrls: false`) that your Workers bind directly by name.
  - `keystonedb/cloudflare` exports Node-safe `keystone()` and `devInstance()` helpers for `cloudflare.config.ts` and local `cf dev` / Vitest sessions.
- **Per-Key TTL & Leases**:
  - `put(key, value, { ttlMs | expiresAtMs })` with client-resolved deadlines, monotonic per-shard clocks, lazy expiry across `get`, `scan`, `count`, `rm`, and CAS, plus multiplexed `DurabilityAlarms<"reapTtl">` background reaping.
  - Expirations emit `"expire"` events to `keystone_outbox` and `keystone_watch_log`, and right siblings automatically arm `reapTtl` alarms on shard splits.
- **Split-Safe Live Watch (`subscribe()`) & `ShardWatchHub`**:
  - `db.subscribe(prefix, options?)` streams `put`, `rm`, and `expire` mutations over Hibernatable WebSockets — returning a Workers RPC `KeystoneWatchHandle` (`iterateWatch(sub)` + `using`) over Service Bindings and an `AsyncIterable<WatchEvent>` on `KeystoneClient`.
  - `ShardWatchHub` dispatches in `O(depth)` time with zero hot-path attachment I/O and zero-wake `ping`/`pong` (**23 ms DO `put` p50** at **32,001 live sockets on one shard**).
  - FIFO split handoff carries `R`'s `beginSplit` clock (`rightInitVersion`), auto-prunes left sockets when `prefix >= splitKey`, and enforces a bounded watch-log compaction fence (`resync_required`).
- **Formal verification expanded**: **48 Spock models**, **2,251 unbounded Z3 proofs**, **29 `bug_*` counterexamples**, **10 `vitest-spock` traces**, **124 tests**.

### Breaking changes

- **Single options object on `put()` and `rm()`**:
  - `put(key, value, { ifAbsent?, expected?, ttlMs?, expiresAtMs?, recordOutbox? })`
  - `rm(key, { ifExists?, expected?, recordOutbox? })`
  - Removed the separate 4th parameter on `put()` and 3rd parameter on `rm()`.

### How to upgrade (`0.1.0` → `0.2.0`)

1. **Bump packages** in your KeystoneDB Worker and caller Workers:
   ```sh
   bun add keystonedb@^0.2.0
   ```
2. **Merge any explicit `recordOutbox` argument** into the options object (standard 3-arg CAS calls like `put(k, v, { ifAbsent: true })` and `rm(k, { expected })` are unchanged):
   ```ts
   // Before (0.1.0)
   await db.put(["user", "alice"], doc, { ifAbsent: true }, { recordOutbox: true });
   await db.rm(["user", "alice"], { expected: doc }, { recordOutbox: true });

   // After (0.2.0)
   await db.put(["user", "alice"], doc, { ifAbsent: true, recordOutbox: true });
   await db.rm(["user", "alice"], { expected: doc, recordOutbox: true });
   ```
3. **Deploy your KeystoneDB Worker first**, then your caller Workers:
   ```sh
   bun run deploy
   ```
   SQLite migrations `0006`–`0009` (`expires_at_ms` + partial index, `keystone_watch_log`, compaction fence) run automatically and idempotently on first shard wake via `DurabilityMigrations` — zero downtime and zero manual SQL steps.

---

## v0.1.0 (2026-12-10)

Initial public release of `keystonedb`, `@keystonedb/shared`, `@keystonedb/client`, and `@keystonedb/server`: ordered tuple keys, canonical JSON CAS, 3-phase Lehman-Yao B-link Durable Object shard splits, jurisdiction propagation, reverse binary-cursor scans, declarative secondary indexes, L1/L2 SWR edge read cache, and rollback-safe `DurabilityMigrations`.
