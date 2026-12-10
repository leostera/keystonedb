---
title: Introduction
description: What KeystoneDB is, why it exists, and how it turns Cloudflare Durable Objects into an infinitely scalable, scale-to-zero edge database.
---

**KeystoneDB** is an open-source, strongly consistent, ordered key-value database built directly on Cloudflare Durable Objects.

It lets you spin up an isolated database on the very first call (`env.KEYSTONE.open("tenant-123")`), hibernate to **$0 idle compute** when untouched (paying only for stored bytes), and **split automatically across Durable Objects** whenever a database grows past a single shard's storage or throughput limits.

## Vision

Cloudflare Durable Objects already give you something extraordinary: single-threaded, strongly consistent, colocated compute and storage at the edge with automatic hibernation. For one tenant, one user, or one AI agent, a single Durable Object beats almost any traditional database setup on latency, simplicity, and idle cost.

The catch is the ceiling. The moment a single tenant outgrows one Durable Object — whether by storage size (approaching the 10 GB SQLite limit) or request rate (saturating single-threaded throughput) — teams end up hand-rolling range partitioning, routing tables, split coordination, pagination cursors, and secondary indexes.

KeystoneDB exists so you never have to choose between the simplicity of Durable Objects and unbounded horizontal scale:

- **One table per entity:** Every user, tenant, repository, or agent gets its own isolated database boundary.
- **Zero sharding ops:** Hot or large shards split live via Lehman-Yao B-link splits without blocking reads or dropping writes.
- **Real database primitives:** FoundationDB-style ordered tuple keys, canonical JSON values, atomic compare-and-swap (`put` and `rm`), forward & reverse paginated scans, exact prefix counts, secondary indexes, and jurisdiction pinning.
- **Formally verified core:** Every distributed protocol (splits, monotonic routing, reverse scans, outbox indexing, read caches, Dekker namespace deletion fences) is specified in Spock, proved unbounded in Z3, and checked against runtime execution traces.

## Core features

| Capability | Details |
| --- | --- |
| **Ordered tuple keys** | Lexicographic encoding for `null`, `boolean`, `number` (IEEE-754 float64), `bigint`, `string`, `Uint8Array`, and nested tuples (`OrderedTerm`). |
| **Canonical JSON values** | Deterministic key-sorted JSON (`EncodedValue`) so byte-level CAS works reliably across callers. |
| **Atomic CAS (`put` & `rm`)** | Linearizable `ifAbsent`, `expected` value matching, and conditional deletes on the owning shard. |
| **Live B-link auto-sharding** | Automatic size-based (byte-median) and RPS-based (hot-key) splits with zero read blocking and `MOVED` self-healing. |
| **Forward & reverse scans** | Split-safe `asc` and `desc` pagination using opaque binary `ScanCursor` tokens and Lehman-Yao right-chase. |
| **Exact prefix counts** | `count(prefix)` aggregates exact counts across arbitrary shard splits. |
| **Split-safe secondary indexes** | `KeystoneIndexedTable` with transactional `keystone_outbox`, Lamport version fencing, trigram search, and online `building → ready` backfill. |
| **Jurisdiction pinning** | Pin a database to `"eu"` or `"fedramp"` once; every future child shard split inherits the jurisdiction fail-closed. |
| **Tunable edge caching** | Direct linearizable DO reads by default, or `KeystoneReadCache` (L1 LRU + Cache API L2 SWR) / Workers Cache up to **76k RPS** at **6.3 ms p50**. |

## Use cases

- **AI agent workspaces:** Give every agent run or multi-agent team its own isolated ordered store for memory, checkpoints, and tool outputs. Hibernates at $0 idle compute when the run ends.
- **Multi-tenant SaaS & control planes:** Isolate every org, workspace, or repository in its own KeystoneDB table. Small tenants stay on 1 hibernating DO; whale tenants auto-shard across dozens of DOs transparently.
- **Sovereign per-user apps:** Pin EU or FedRAMP customers to compliant jurisdictions in a single option while serving hot reads from the edge.

## What KeystoneDB is not

- **Not a SQL query engine.** KeystoneDB uses SQLite *internally* inside each Durable Object as its local B-tree storage engine, but exposes an ordered tuple KV + secondary index model (similar in spirit to FoundationDB), not distributed SQL joins.
- **Not a multi-shard 2PC transaction coordinator.** Point operations (`get`, `put`, `rm`, CAS) are strictly linearizable on their owning shard; cross-table coordination (such as namespace deletion) uses lock-free Dekker + generation fencing rather than two-phase commit.
