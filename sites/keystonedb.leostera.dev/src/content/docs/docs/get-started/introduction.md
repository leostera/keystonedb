---
title: Introduction
description: What KeystoneDB is, why it is built on Cloudflare Durable Objects, and when to reach for it.
---

KeystoneDB is an ordered edge database built directly on Cloudflare Durable Objects.

With a single line of code, your Worker can open a strongly consistent, isolated database for any user, workspace, repository, or AI agent. You do not provision clusters, configure connection pools, or pay for idle compute. When a database is quiet, its Durable Object hibernates and you pay only for the bytes stored on disk.

## Why build on Durable Objects

Durable Objects already give you three things that are hard to get from a traditional hosted database:

- **Instant isolation.** Opening a new tenant database takes no schema provisioning or control-plane API call — just pass the tenant name to `env.KEYSTONE.open(name)`.
- **Zero idle compute.** Inactive databases sleep automatically. Thousands of quiet workspaces cost nothing in compute until a request arrives.
- **Single-threaded consistency.** Each Durable Object runs requests serially against its local SQLite storage, so point reads and compare-and-swap writes are linearizable without distributed consensus overhead.

The catch is the single-object ceiling. Once one tenant grows past a Durable Object's storage limit (10 GB) or saturates a single object's request rate, teams normally have to build their own sharding layer, routing table, pagination cursors, and secondary indexes.

KeystoneDB handles that layer for you. Every database begins as a single Durable Object shard and splits automatically into a B-link chain of shards as it grows — without interrupting reads or changing your application code.

## What KeystoneDB provides

| If you need to… | Reach for… | Where to read more |
| --- | --- | --- |
| Store and range-scan ordered records per tenant | `env.KEYSTONE.open(table)` | [Quick Start](/docs/get-started/quickstart/) |
| Scale past one Durable Object's storage or RPS | Automatic 3-phase B-link splits | [B-link Splits & Routing](/docs/design/splits-and-routing/) |
| Expire leases automatically and push live key updates | `ttlMs` / `expiresAtMs` & `subscribe()` | [Per-Key TTL & Live Watch](/docs/design/ttl-and-watch/) |
| Query by email, tag, slug, or substring | `KeystoneIndexedTable` | [Secondary Indexes & Outbox](/docs/design/secondary-indexes/) |
| Delete an entire tenant safely under concurrent writes | Dekker generation fencing | [Consistency, Scans & Fences](/docs/design/consistency-and-scans/) |
| Serve 10k–76k RPS on hot keys | `KeystoneReadCache` & edge SWR | [Edge Read Caching](/docs/design/caching/) |
| Keep EU or FedRAMP data strictly inside one jurisdiction | `{ jurisdiction: "eu" }` | [Jurisdictions](/docs/design/jurisdictions/) |

## Know the contract

Before putting KeystoneDB in front of production traffic, keep four guarantees in mind:

- **Point operations are linearizable.** `get`, `put`, `rm`, and compare-and-swap execute inside the owning shard's SQLite transaction.
- **Reads stay live during splits.** Only writes to the upper half of a splitting shard pause briefly and retry automatically via `KeystoneClient`.
- **Secondary indexes are eventually consistent.** Updates flow through a split-safe transactional outbox with Lamport version fencing, so indexes converge without losing updates or regressing to stale values.
- **One database per tenant is the default unit.** Isolation comes from separate Durable Objects, not row-level filters inside a shared cluster.

Ready to try it? Head to the [Quick Start](/docs/get-started/quickstart/) to wire up a working Worker in three files, or explore the interactive [Architecture Overview](/docs/design/overview/).
