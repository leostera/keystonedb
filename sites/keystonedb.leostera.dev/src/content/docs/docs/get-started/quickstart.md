---
title: Quick Start
description: Install KeystoneDB, bind its Durable Objects in a Cloudflare Worker, and run your first strongly consistent reads, CAS writes, scans, and secondary indexes.
---

Get KeystoneDB running inside a Cloudflare Worker in under a minute.

## 1. Install

Install the umbrella `keystonedb` package (which re-exports `@keystonedb/shared`, `@keystonedb/client`, `@keystonedb/server`, and `@keystonedb/server/core`):

```sh
bun add keystonedb
# or: npm install keystonedb
```

If you prefer granular packages, install only what each Worker needs:

```sh
bun add @keystonedb/server @keystonedb/client @keystonedb/shared
```

## 2. Export the Durable Objects & RPC Entrypoint

Create a KeystoneDB storage Worker (`src/index.ts`) that exports the three Durable Object classes and the `Keystone` Workers RPC entrypoint:

```ts
import {
  Keystone,
  KeystoneOutboxDrainerDO,
  KeystoneRouterDO,
  KeystoneShardDO,
} from "keystonedb/server";

export {
  Keystone,
  KeystoneShardDO,
  KeystoneRouterDO,
  KeystoneOutboxDrainerDO,
};

export default Keystone;
```

## 3. Configure Durable Object Bindings

Bind the three SQLite-backed Durable Objects in `wrangler.jsonc` (or `cloudflare.config.ts`):

```jsonc
{
  "name": "my-keystone",
  "main": "src/index.ts",
  "compatibility_date": "2026-11-15",
  "durable_objects": {
    "bindings": [
      { "name": "KEYSTONE_SHARD", "class_name": "KeystoneShardDO" },
      { "name": "KEYSTONE_ROUTER", "class_name": "KeystoneRouterDO" },
      { "name": "KEYSTONE_OUTBOX_DRAINER", "class_name": "KeystoneOutboxDrainerDO" }
    ]
  },
  "migrations": [
    {
      "tag": "v1",
      "new_sqlite_classes": [
        "KeystoneShardDO",
        "KeystoneRouterDO",
        "KeystoneOutboxDrainerDO"
      ]
    }
  ]
}
```

Then connect any application Worker to your KeystoneDB Worker via a [Workers RPC Service Binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/):

```jsonc
{
  "services": [
    {
      "binding": "KEYSTONE",
      "service": "my-keystone",
      "entrypoint": "Keystone"
    }
  ]
}
```

## 4. Open a Database and Read / Write

Use Explicit Resource Management (`using`) so the RPC `RpcTarget` handle disposes cleanly when the request finishes:

```ts
export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    // One isolated database per tenant — spins up on first call, hibernates when idle
    using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

    // Atomic conditional insert (CAS ifAbsent)
    const created = await db.put(
      ["user", "alice"],
      { role: "admin", active: true },
      { ifAbsent: true },
    );

    // Strongly consistent point read
    const got = await db.get(["user", "alice"]);

    // Atomic conditional update (CAS expected value)
    await db.put(
      ["user", "alice"],
      { role: "owner", active: true },
      { expected: { role: "admin", active: true } },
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

    return Response.json({ created, got, page, total, stats });
  },
};
```

## 5. Paginate Across Shards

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

## 6. Per-Key TTL & Live Subscriptions

Attach per-key leases (`ttlMs` or `expiresAtMs`) directly to `put()`, and stream live key or prefix mutations over split-safe Hibernatable WebSockets with `subscribe()`:

```ts
// Acquire a 30-second lease atomically
await db.put(["lease", "worker-1"], { ok: true }, { ifAbsent: true, ttlMs: 30_000 });

// Stream live put, rm, and expire events across shard splits
await using stream = await db.subscribe(["user"], { includeInitial: true });
for await (const event of stream) {
  if (event.type === "resync_required") break;
  console.log(event.type, event.key, event.value);
}
```

## 7. Next Steps

- Understand the component topology in [Architecture Overview](/docs/design/overview/).
- Learn how keys sort and encode in [Data Model & Tuple Encoding](/docs/design/data-model/).
- Dive into the live splitting protocol in [B-link Splits & Routing](/docs/design/splits-and-routing/).
- Explore leases and 32k-socket live subscriptions in [Per-Key TTL & Live Watch](/docs/design/ttl-and-watch/).
- Add secondary indexes in [Secondary Indexes & Outbox](/docs/design/secondary-indexes/).
