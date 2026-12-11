# KeystoneDB

A strongly consistent, self-splitting **edge database with TTL leases and live WebSocket subscriptions** built natively on **Cloudflare SQLite Durable Objects**.

KeystoneDB combines the FoundationDB ordered tuple-KV core, etcd-style compare-and-swap leases (`ttlMs` / `expiresAtMs`), and split-safe Hibernatable WebSocket push (`subscribe()` scaling to **32,001 live sockets per shard with 0 ms write overhead**) — deployed in your own Cloudflare account with zero idle compute and zero external infrastructure.

Docs & live benchmarks: **[keystonedb.leostera.dev](https://keystonedb.leostera.dev)**

## Quickstart (`keystonedb create`)

Scaffold a self-contained, private KeystoneDB Worker and deploy it to your Cloudflare account:

```sh
bunx keystonedb create my-db
cd my-db
bun install
bun run deploy
```

Bind it by name from any application Worker's `cloudflare.config.ts`:

```ts
import { bindings, defineConfig } from "cf/config";

export default defineConfig({
  worker: {
    name: "my-app",
    entrypoint,
    compatibilityDate: "2026-12-07",
    env: {
      KEYSTONE: bindings.worker({ worker: "my-db" }),
    },
  },
});
```

Open isolated databases, acquire TTL leases, and subscribe to live updates over Workers RPC:

```ts
import { iterateWatch } from "keystonedb/client";

using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

// Atomic conditional lease with automatic expiry + DO alarm reaping
await db.put(["lease", "deploy-lock"], { holder: "worker-7" }, { ifAbsent: true, ttlMs: 30_000 });

// Split-safe Hibernatable WebSocket subscription (0 missed events across live splits)
using sub = await db.subscribe(["config", "prod"], { includeInitial: true });
for await (const event of iterateWatch(sub)) {
  if (event.type === "resync_required") break;
  console.log(event.type, event.key, event.value, event.version);
}

// Forward or reverse cursor-paginated prefix scan + exact split-safe count
const page = await db.scan({ prefix: ["user"], direction: "desc", limit: 50 });
const { count } = await db.count(["user"]);
```

For local development inside your app's `cf dev` session, attach `devInstance()` from `keystonedb/cloudflare` in `vite.config.ts`:

```ts
import { cloudflare } from "@cloudflare/vite-plugin";
import { devInstance } from "keystonedb/cloudflare";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [cloudflare({ auxiliaryWorkers: [devInstance({ name: "my-db" })] })],
});
```

## Highlights

- **Self-hosted in one command (`bunx keystonedb create`)** — Generates a private Worker (`workersDev: false`, `previewUrls: false`) that your Workers bind directly over RPC, plus `devInstance()` for local dev & tests.
- **Per-Key TTL & Leases** — `put(k, v, { ttlMs | expiresAtMs })` with client-resolved deadlines, monotonic per-shard clocks, lazy expiry across reads/scans/counts/CAS, and multiplexed `DurabilityAlarms<"reapTtl">` background reaping that emits `"expire"` events to outbox & watch streams and arms right siblings on split.
- **Split-Safe Live Watch (`subscribe()` + `ShardWatchHub`)** — Hibernatable WebSocket push with `O(depth)` prefix-bucket dispatch, zero hot-path attachment I/O, zero-wake `ping`/`pong`, FIFO split barriers carrying `R`'s `beginSplit` clock, and automatic left-socket pruning. Measured flat at **23 ms DO `put` p50** with **32,001 live sockets on a single shard** (`0 ms` overhead).
- **Self-splitting B-link SQLite Durable Object shards** — Starts as a single Durable Object (`1` RPC per read/write). When storage or RPS climbs, splits online (`1 → 19 shards`, `0` lost writes) while preserving jurisdiction (`eu`, `fedramp`) fail-closed across every child split.
- **Ordered tuple keys, CAS, secondary indexes & edge caching** — FoundationDB-style tuple encoding, canonical JSON CAS on `put` and `rm`, forward & reverse binary-cursor `scan`, exact prefix `count`, `KeystoneIndexedTable` (split-safe outbox + trigram search), and `KeystoneReadCache` (edge SWR up to **76k RPS** at **6.3 ms p50**).
- **Formally verified** — **7 [Spock](https://spock.leostera.dev) formal specs** (`spec/*.spock`) across **48 models** and **2,251 unbounded Z3 inductive proofs** (including 29 deliberate `bug_*` mutation counterexamples), paired with **10 `vitest-spock` runtime conformance traces**.

## Packages

| Package                                   | Description                                                                                                              |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| [`keystonedb`](./packages/keystonedb)     | Umbrella package + `keystonedb create` CLI + `keystonedb/cloudflare` (`keystone()`, `devInstance()`)                     |
| [`@keystonedb/shared`](./packages/shared) | Tuple encoding, canonical JSON, cursors, branded types, wire DTOs, errors (**0 runtime deps**)                           |
| [`@keystonedb/client`](./packages/client) | Routing client, isolate LRU route cache, `KeystoneWatchStream`, `KeystoneReadCache`, `KeystoneIndexedTable`              |
| [`@keystonedb/server`](./packages/server) | `KeystoneShardDO`, `KeystoneRouterDO`, `KeystoneOutboxDrainerDO`, `ShardWatchHub`, `Keystone` RPC entrypoint, migrations |
| [`@keystonedb/worker`](./worker)          | Reference deployable Cloudflare Worker (RPC + Hono/Valibot HTTP API)                                                     |

## Non-Goals (By Design)

- **No cross-shard multi-key ACID transactions / 2PC** — atomicity is per-key CAS. Use per-tenant tables (1 table = 1 shard for 99.9% of tenants), Dekker generation fences (`spec/keystone-dekker-fence.spock`), or the split-safe outbox for cross-key workflows.
- **Range-partitioned keys** — monotonic global keys (such as bare timestamps) write to the rightmost shard unless prefixed by tenant or bucket.

## Development

```bash
bun install
bun run build        # Compile all packages via tsc -b
bun run check        # Build, typecheck, lint, and format check
bun run guard        # Semguard architectural lint rules
bun run test         # Unit, property, CLI, and Cloudflare workerd tests
bun run specs        # 48 Spock models + 2,251 unbounded Z3 proofs
bun run traces       # 10 vitest-spock runtime trace conformance tests
bun run publish:all --dry-run
```

## License

MIT
