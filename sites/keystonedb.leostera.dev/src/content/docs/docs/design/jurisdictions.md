---
title: Jurisdictions & Data Residency
description: How KeystoneDB pins tables to EU or FedRAMP jurisdictions and propagates residency fail-closed across every child shard split.
---

Cloudflare Durable Objects support regional jurisdiction constraints (`"eu"` and `"fedramp"`). In a naive sharded design, it is dangerously easy for a root shard to start in `"eu"` while a background alarm-triggered split spawns a child shard in the default global namespace.

KeystoneDB makes **jurisdiction residency a fail-closed architectural invariant**.

## Opening a Jurisdiction-Pinned Table

Pass `{ jurisdiction }` when opening a table over Workers RPC:

```ts
// Every shard, router, and drainer for this table stays inside the EU jurisdiction
using euUsers = env.KEYSTONE.open("acme-eu-users", { jurisdiction: "eu" });
```

Supported values are validated at the boundary by the branded `Jurisdiction` parser (`VALID_JURISDICTIONS = ["eu", "fedramp"]`). Unknown strings throw immediately before any Durable Object stub is resolved.

## Fail-Closed Propagation Across Splits

1. **Root initialization:** `KeystoneShardCore.initRoot(tableName, jurisdiction)` persists `jurisdiction` durably inside `shard_meta`.
2. **Stub creation:** `KeystoneShardDO`, `KeystoneRouterDO`, and `KeystoneOutboxDrainerDO` always resolve sibling and router stubs via `namespace.jurisdiction(j).get(id)` whenever `jurisdiction !== null`.
3. **Logical split copy (`SplitCopyPayload`):** The wire DTO carries `jurisdiction`. `applySplitCopy()` writes that exact jurisdiction into the new child shard's `shard_meta`.
4. **Verbatim SQLite snapshot settle:** `settleSnapshot()` preserves the persisted `jurisdiction` column unchanged while stripping transient split/alarm state.
5. **Isolate route cache isolation:** `TableRouteCacheRegistry` keys isolate route caches by `(jurisdiction ?? "global", tableName)` so a global table named `"users"` and an EU table named `"users"` can never cross-pollinate cached shard IDs.

## Local Testing Note (`workerd`)

Cloudflare's local `workerd` runtime currently throws `"Jurisdiction restrictions are not implemented in workerd"` when calling `namespace.jurisdiction(...)`. KeystoneDB's unit and integration test suites verify both:

- Full jurisdiction persistence, logical split copy propagation, snapshot settle preservation, and route cache isolation in `packages/server/test/jurisdiction.test.ts`.
- Explicit fail-closed behavior in `worker/test/jurisdiction.test.ts` confirming `env.KEYSTONE.open(..., { jurisdiction: "eu" })` calls `namespace.jurisdiction("eu")` rather than silently falling back to global.
