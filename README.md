# KeystoneDB

A tiny, strongly consistent, self-splitting **B-link ordered KV database** built natively on **Cloudflare SQLite Durable Objects**.

KeystoneDB sits in the FoundationDB-core sweet spot: a minimal ordered tuple key-value primitive with compare-and-swap, split-safe forward and reverse range scans, exact prefix counts, jurisdiction-safe auto-sharding, and a split-safe transactional outbox for declarative secondary indexes — with zero external infrastructure.

## Highlights

- **Ordered composite tuple keys & canonical JSON values** — FoundationDB-style tuple encoding (`null`, `boolean`, `bigint`, total-ordered `number`, `string`, `Uint8Array`, nested tuples) sorts natively in SQLite `BLOB PRIMARY KEY` order (`["users", orgId, userId]`), paired with canonical sorted-key JSON values for deterministic CAS.
- **Self-splitting B-link SQLite Durable Object shards** — Starts as a single Durable Object (`1` RPC per read/write). When a shard crosses its row, byte, or RPS threshold, it splits online via Lehman-Yao B-link right-pointers (`MOVED` hints, non-blocking left-half writes, idempotent copy) while preserving Durable Object jurisdiction (`eu`, `fedramp`, `fedramp-high`, `us`).
- **Strong single-key semantics** — Linearizable `get`, unconditional & CAS `put` (`ifAbsent` / `expected`), unconditional & CAS `rm`, split-safe `asc` and `desc` cursor-paginated `scan`, exact prefix `count`, and 1-RPC monotonic router `stats`.
- **Optional read caching & declarative secondary indexes** — `KeystoneReadCache` (L1 LRU + `caches.default` L2 + SWR, never caching negative lookups) and `KeystoneIndexedTable` + `KeystoneOutboxDrainerDO` (split-safe per-shard outbox, bounded backpressure, online backfill, trigram search).
- **Rollback-safe SQLite migrations** — Powered by `durability` (`DurabilityMigrations`) with automatic rollback on safe code downgrades.
- **Formally verified** — 5 [Spock](https://spock.leostera.dev) formal specs (`spec/*.spock`) with **2,059 unbounded Z3 inductive proof obligations** across 37 models (including 21 deliberate mutation bug models), paired with `vitest-spock` runtime trace conformance tests.

## Packages

| Package                                   | Description                                                                                             |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| [`keystonedb`](./packages/keystonedb)     | Umbrella package re-exporting `@keystonedb/shared`, `@keystonedb/client`, and `@keystonedb/server`      |
| [`@keystonedb/shared`](./packages/shared) | Tuple encoding, canonical JSON, cursors, branded types, wire DTOs, errors (**0 runtime deps**)          |
| [`@keystonedb/client`](./packages/client) | Routing client, isolate LRU route cache, SWR `KeystoneReadCache`, `KeystoneIndexedTable`                |
| [`@keystonedb/server`](./packages/server) | `KeystoneShardDO`, `KeystoneRouterDO`, `KeystoneOutboxDrainerDO`, `Keystone` RPC entrypoint, migrations |
| [`@keystonedb/worker`](./worker)          | Reference deployable Cloudflare Worker (private template with RPC + Hono/Valibot HTTP API)              |

## Quickstart (Workers RPC)

```bash
bun add keystonedb
```

```ts
import { Keystone, KeystoneRouterDO, KeystoneShardDO } from "keystonedb/server";

export { Keystone, KeystoneRouterDO, KeystoneShardDO };
```

From any Worker with a `KEYSTONE` service binding:

```ts
using users = env.KEYSTONE.open("users");

// CAS insert (only succeeds if absent)
await users.put(["user", "org_1", "u_42"], { role: "admin" }, { ifAbsent: true });

// Strong point read
const row = await users.get(["user", "org_1", "u_42"]);

// Forward or reverse cursor-paginated prefix scan
const page = await users.scan(["user", "org_1"], { limit: 50, direction: "desc" });

// Exact split-safe prefix count
const { count } = await users.count(["user", "org_1"]);

// Jurisdiction-pinned table (propagated across all future child shard splits)
using euUsers = env.KEYSTONE.open("users", { jurisdiction: "eu" });
```

## Non-Goals (By Design)

- **No cross-shard multi-key ACID transactions / 2PC** — atomicity is per-key CAS. Use per-tenant tables (1 table = 1 shard for 99.9% of tenants), Dekker generation fences (`spec/keystone-dekker-fence.spock`), or the split-safe outbox for cross-key workflows.
- **Range-partitioned keys** — monotonic global keys (such as bare timestamps) write to the rightmost shard unless prefixed by tenant or bucket.

## Development

```bash
bun install
bun run build        # Compile all packages via tsc -b
bun run check        # Build, typecheck, lint, and format check
bun run guard        # Semguard architectural lint rules
bun run test         # Unit, property, and Cloudflare workerd tests
bun run specs        # Spock model checks + 2,059 unbounded Z3 proofs
bun run traces       # vitest-spock runtime trace conformance tests
bun run publish:all --dry-run
```

## License

MIT
