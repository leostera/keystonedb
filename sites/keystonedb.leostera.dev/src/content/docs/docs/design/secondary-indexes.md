---
title: Secondary Indexes & Outbox
description: Split-safe declarative secondary indexes via transactional keystone_outbox, Lamport version fencing, bounded backpressure, and online backfill.
---

`KeystoneIndexedTable` (`@keystonedb/client`) adds **declarative, split-safe secondary indexes** on top of any KeystoneDB primary table — including multi-key and trigram full-text indexes.

## Usage

```ts
import { KeystoneIndexedTable, extractTrigrams } from "keystonedb/client";

const repos = new KeystoneIndexedTable({
  primary: env.KEYSTONE.open("repos"),
  indexes: {
    byUpdated: (key, doc) => [[doc.updatedAt, key[1]]],
    byName: (_key, doc) =>
      extractTrigrams(doc.name).map((tri) => [tri, doc.name]),
  },
});

await repos.put(["repo", "keystonedb"], {
  name: "keystonedb",
  updatedAt: Date.now(),
});

// Query secondary index with ordered prefix / range scans
const hits = await repos.queryIndex("byName", {
  prefix: ["key"],
  limit: 20,
});
```

## How Split-Safe Outbox Indexing Works

Secondary indexes live in dedicated KeystoneDB tables (which themselves auto-shard independently). Keeping them consistent with a primary table that splits live requires four invariants (all proved in `spec/keystone-index.spock`):

### 1. Transactional Outbox (`keystone_outbox`)

Every primary `put` or `rm` with `recordOutbox: true` atomically appends an entry into `keystone_outbox` inside the **same SQLite transaction** as the KV mutation, stamped with a shard-monotonic `LamportVersion` (`version_clock`):

```text
keystone_outbox(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  key BLOB NOT NULL,
  op TEXT NOT NULL,         -- 'put' | 'rm'
  value BLOB,
  version INTEGER NOT NULL  -- Lamport version_clock
)
```

### 2. Split Partitioning + Monotonic `version_clock`

When a primary shard splits at `mid`:

- Outbox rows with `key >= mid` move atomically to the right shard `R` alongside their KV rows.
- `R` inherits `version_clock = S.version_clock` so future mutations on `R` always carry strictly greater Lamport versions than any pre-split mutation for the same key.

### 3. Version-Fenced Index Application & Apply-Before-Ack

Because outbox entries from `S` and `R` can drain concurrently or replay after a crash, every index row stores the `LamportVersion` that produced it:

- An incoming outbox mutation with version `v` is applied **only if `v > storedVersion`**; stale or out-of-order replays are safely ignored.
- The drainer strictly follows **apply-before-ack**: it only calls `ackOutbox(shardId, upToSeq)` *after* every index write for that batch succeeds. If an index write fails, unacked entries remain in `keystone_outbox` and retry cleanly.

### 4. Bounded Outbox Backpressure & Alarm Drainer

To guarantee an unreachable index can never cause unbounded outbox growth on a primary shard:

- When `outboxRows >= maxOutboxRows` (default 10,000), mutating `put` / `rm` calls fail closed with `OVERLOADED: OUTBOX_BACKPRESSURE` without mutating KV or dropping events.
- **`KeystoneOutboxDrainerDO`** uses a SQLite-persisted generation counter (`pending_gen` / `drained_gen`) to coalesce wakeup bursts from shards into a single alarm loop, draining all pending shards and returning to $0 idle hibernation once empty.

## Online Backfill (`building → ready`)

Adding a new index to an existing table never requires downtime:

1. The index starts in `"building"` status while live outbox events begin streaming into it with live Lamport versions.
2. A background backfill scans the primary table and writes historical entries at version `0` (or fenced below live versions), so backfill **never overwrites** a newer live mutation or delete.
3. Once backfill completes and catches up to the current outbox head, the index transitions to `"ready"` and serves queries.
