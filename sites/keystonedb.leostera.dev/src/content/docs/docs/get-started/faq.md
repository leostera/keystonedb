---
title: FAQ
description: Common engineering questions about KeystoneDB's sharding, hibernation economics, consistency guarantees, and trade-offs.
---

## Why build on Durable Objects instead of a managed database?

Durable Objects already provide strongly consistent, single-threaded compute colocated with persistent SQLite storage across Cloudflare's network, with zero connection pools and automatic hibernation. Building KeystoneDB directly on Durable Objects means:

- **Zero provisioning latency:** Calling `env.KEYSTONE.open("user-42")` creates an isolated database on the first request.
- **Zero idle compute:** Dormant databases hibernate automatically; you pay only for stored bytes.
- **Zero external network hops or credentials:** Communication happens over Workers RPC inside the same Cloudflare deployment.

## What does an idle database cost?

**$0 in compute.** When a table's Durable Objects are not receiving requests or alarms, Cloudflare hibernates them automatically. You only pay Durable Objects storage pricing for the bytes actually persisted. This makes the **one-database-per-user / per-tenant / per-agent** pattern economically viable even when 99% of your databases are idle at any given moment.

## When does a shard split?

`KeystoneShardDO` monitors two thresholds automatically (both configurable via `KeystoneShardConfig`):

1. **Size trigger (`splitBytes`, default 512 MiB):** Prevents any single shard from approaching Durable Objects' storage limit (`maxBytes`, default 1 GiB soft ceiling with `OVERLOADED: SHARD_SIZE_LIMIT` backpressure). Picks the **byte-weighted median key** so both halves start balanced.
2. **RPS trigger (`maxRps`, default 800 RPS over a 10 s sliding window with immediate 1 s burst detection):** Tracks hot keys via `ShardLoadTracker` and picks a **hot-key-aware split point** to isolate skewed traffic onto its own shard.

A configurable `splitCooldownMs` (default 30 s) prevents split storms while load settles.

## Do reads block during a split?

**No.** Reads (`get`, `scan`, `count`) remain live throughout the entire split lifecycle. Only mutations (`put`, `rm`, CAS) pause briefly during the atomic cutover window (`beginSplit` → `applySplitCopy` → `commitSplit`) and are transparently retried by `KeystoneClient` with exponential backoff and `MOVED` redirect chasing.

## How does KeystoneDB compare to D1, Workers KV, and raw Durable Objects?

| System | Ordering & Range Scans | Consistency | Horizontal Scale per Table | Idle Compute |
| --- | --- | --- | --- | --- |
| **Workers KV** | Prefix list (eventual) | Eventually consistent | Global | $0 |
| **Cloudflare D1** | Full SQL | Single primary | 10 GB / 1 primary per DB | $0 |
| **Raw Durable Object** | Local SQLite | Linearizable | 10 GB / ~1k RPS ceiling | $0 |
| **KeystoneDB** | Ordered tuples, `asc`/`desc` scans, secondary indexes | Linearizable point ops + tunable edge SWR | **Auto-splits 1 → N DOs live** | **$0** |

## Can I enforce EU or FedRAMP data residency?

Yes. Pass `{ jurisdiction: "eu" }` or `{ jurisdiction: "fedramp" }` to `env.KEYSTONE.open(table, { jurisdiction })`. KeystoneDB persists the jurisdiction in shard metadata and propagates it fail-closed into every child shard split, router stub, and outbox drainer — a child split can never accidentally spill into the global jurisdiction. See [Jurisdictions](/docs/design/jurisdictions/).

## Should I put all tenants in one table or one table per tenant?

**One table per tenant** (or per user, workspace, repo, or agent). Because idle tables hibernate at $0 compute and `TableRouteCacheRegistry` bounds isolate route cache memory with an LRU, per-tenant tables give you physical blast-radius isolation, clean per-tenant `stats()`, optional per-tenant jurisdiction pinning, and independent auto-sharding.
