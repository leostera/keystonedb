---
title: Configuration & Migrations
description: Shard limits, split thresholds, client retry/hop budgets, isolate cache sizing, and DurabilityMigrations schema upgrades & rollbacks.
---

## Shard Limits (`KeystoneShardConfig`)

Default shard limits are exported from `@keystonedb/shared` (`DEFAULT_SHARD_CONFIG`):

| Option | Default Constant | Default Value | Purpose |
| --- | --- | --- | --- |
| `maxBytes` | `DEFAULT_MAX_SHARD_BYTES` | `1 GiB` | Soft storage ceiling per shard; growing writes return `OVERLOADED: SHARD_SIZE_LIMIT` until split completes. |
| `splitBytes` | `DEFAULT_SPLIT_BYTES` | `512 MiB` | Triggers an automatic byte-median B-link split. |
| `maxRps` | `DEFAULT_MAX_RPS` | `800` | Sliding-window RPS threshold triggering a hot-key B-link split. |
| `rpsWindowSeconds` | `DEFAULT_RPS_WINDOW_SECONDS` | `10` | Window size for `ShardLoadTracker` (with immediate 1 s burst flood detection). |
| `splitCooldownMs` | `DEFAULT_SPLIT_COOLDOWN_MS` | `30_000` | Minimum interval between consecutive splits on the same shard. |
| `maxOutboxRows` | `DEFAULT_MAX_OUTBOX_ROWS` | `10_000` | Bounded outbox cap; mutating writes fail closed with `OVERLOADED: OUTBOX_BACKPRESSURE` above this threshold. |
| `maxLatenessMs` | `DEFAULT_MAX_LATENESS_MS` | `5_000` | Maximum clock-skew / staleness guard for background split scheduling. |

## Client Routing & Retries (`KeystoneClientConfig`)

`DEFAULT_CLIENT_CONFIG` (`@keystonedb/client`) controls client hop limits and transient backpressure retries separately so retries never masquerade as redirect loops:

- **Routing hops (`maxHops`):** Caps consecutive `MOVED` redirects per operation (refreshing from `KeystoneRouterDO` automatically after 2 `MOVED` hops).
- **Overload retries (`maxRetries`, `backoff`):** Jittered exponential backoff (`backoffDelayMs`, `DEFAULT_BACKOFF_CONFIG`) for transient `OVERLOADED` responses (`SPLIT_IN_PROGRESS`, runtime DO overload).
- **Isolate route cache LRU (`DEFAULT_MAX_ISOLATE_TABLE_CACHES`):** Defaults to `1_024` distinct `(jurisdiction, tableName)` route tables per isolate so multi-tenant Workers stay strictly memory-bounded.

## Schema Migrations (`DurabilityMigrations`)

Both `KeystoneShardCore` and `KeystoneRouterCore` manage their internal SQLite schemas via `durability`'s `DurabilityMigrations` (`packages/server/src/migrations.ts`):

- **Warm fast path:** `isKeystoneSchemaCurrent()` skips migration work when the stored schema version already matches.
- **Forward upgrades:** Legacy unversioned shards upgrade seamlessly into tracked `keystone_shard_migrations` / `keystone_router_migrations` history tables without losing data.
- **Safe automatic rollback on code downgrade:** Down scripts are persisted alongside migration history; rolling a Worker back by 1 or 2 schema versions automatically reverts cleanly inside an atomic transaction. Downgrading by more than 2 versions refuses automatic rollback to protect data integrity.
- **Atomic failure recovery:** Any error mid-migration rolls back the entire SQLite transaction, leaving prior schema and data intact.
