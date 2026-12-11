---
title: Quick Start
description: Scaffold a self-hosted KeystoneDB Worker with `bunx keystonedb create`, deploy it to your Cloudflare account, and bind it from any Worker over RPC.
---

KeystoneDB runs inside your own Cloudflare account as a private Worker with no public URL (`workersDev: false`, `previewUrls: false`). Scaffold an instance once, deploy it, and bind it from as many Workers as you like over [Workers RPC](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/).

## 1. Create & Deploy an Instance

Scaffold a self-contained `./my-db/` project:

```sh
bunx keystonedb create my-db
cd my-db
bun install
bun run deploy
```

`keystonedb create` generates a tiny project whose `index.ts` re-exports KeystoneDB's Durable Objects and whose `cloudflare.config.ts` uses `keystone()` from `keystonedb/cloudflare`:

```ts
// my-db/cloudflare.config.ts
import { defineConfig } from "cf/config";
import { keystone } from "keystonedb/cloudflare";
import * as entrypoint from "./index.ts" with { type: "cf-worker" };

export default defineConfig({
  worker: keystone({
    // Apps bind to this Worker name. Never rename it once there is data.
    name: "my-db",
    entrypoint,
  }),
});
```

The first `bun run deploy` provisions the `my-db` Worker and its three SQLite-backed Durable Object classes (`KeystoneShardDO`, `KeystoneRouterDO`, `KeystoneOutboxDrainerDO`) directly in your account.

## 2. Bind It From Your Worker

In your application Worker's `cloudflare.config.ts`, bind `my-db` by name:

```ts
// my-app/cloudflare.config.ts
import { bindings, defineConfig } from "cf/config";
import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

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

Install `keystonedb` in your app for types and client helpers:

```sh
bun add keystonedb
```

## 3. Open a Database, Acquire Leases & Read/Write

Use Explicit Resource Management (`using`) so the RPC handle disposes cleanly at the end of the request:

```ts
export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    // One isolated database per tenant — spins up on first call, hibernates at $0 when idle
    using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

    // Atomic conditional insert (CAS ifAbsent) with a 30-second lease
    const lease = await db.put(
      ["lease", "deploy-lock"],
      { holder: "worker-7" },
      { ifAbsent: true, ttlMs: 30_000 },
    );

    // Strongly consistent point read
    const got = await db.get(["lease", "deploy-lock"]);

    // Atomic conditional update (CAS expected value)
    await db.put(
      ["user", "alice"],
      { role: "owner" },
      { expected: { role: "admin" } },
    );

    // Split-safe reverse scan with opaque binary cursor
    const page = await db.scan({
      prefix: ["user"],
      direction: "desc",
      limit: 25,
    });

    // Exact prefix count & 1-RPC cached shard stats
    const total = await db.count(["user"]);
    const stats = await db.stats();

    return Response.json({ lease, got, page, total, stats });
  },
};
```

## 4. Subscribe to Live Updates

Stream `put`, `rm`, and `expire` mutations for any key or tuple prefix over split-safe Hibernatable WebSockets — zero polling, zero dropped events across live shard splits:

```ts
import { iterateWatch } from "keystonedb/client";

using sub = await db.subscribe(["config", "prod"], {
  includeInitial: true,
});

for await (const event of iterateWatch(sub)) {
  if (event.type === "resync_required") {
    // Bounded watch log compacted while disconnected — re-scan prefix
    break;
  }
  console.log(event.type, event.key, event.value, event.version);
}
```

## 5. Run Locally With `devInstance`

Run a local KeystoneDB instance inside your app's own `cf dev` session using `devInstance()` from `keystonedb/cloudflare`. It only runs in local development and tests — production deploys ship your app alone and bind to `my-db`:

```ts
// my-app/vite.config.ts
import { cloudflare } from "@cloudflare/vite-plugin";
import { devInstance } from "keystonedb/cloudflare";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [
    cloudflare({
      auxiliaryWorkers: [devInstance({ name: "my-db" })],
    }),
  ],
});
```

## 6. Paginate Across Shards

`scan()` returns a self-contained binary `nextCursor` (`ScanCursorToken`) that survives arbitrary concurrent splits between pages:

```ts
let cursor: string | undefined;
const allUsers = [];

while (true) {
  const page = await db.scan({
    prefix: ["user"],
    direction: "asc",
    limit: 100,
    ...(cursor !== undefined ? { cursor } : {}),
  });
  allUsers.push(...page.items);
  if (page.nextCursor === null) break;
  cursor = page.nextCursor;
}
```

## 7. Next Steps

- Understand the component topology in [Architecture Overview](/docs/design/overview/).
- Explore leases and 32k-socket live subscriptions in [Per-Key TTL & Live Watch](/docs/design/ttl-and-watch/).
- Dive into the live splitting protocol in [B-link Splits & Routing](/docs/design/splits-and-routing/).
- Learn how keys sort and encode in [Data Model & Tuple Encoding](/docs/design/data-model/).
- Add secondary indexes in [Secondary Indexes & Outbox](/docs/design/secondary-indexes/).
- Check release notes and upgrade steps on every version bump in [Changelog & Upgrades](/docs/operations/changelog/) (or via `bunx keystonedb changelog`).
