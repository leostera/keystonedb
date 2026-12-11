# `keystonedb`

**KeystoneDB** — a strongly consistent, self-splitting edge database with **Per-Key TTL leases** and **split-safe Hibernatable WebSocket subscriptions** (32k live sockets/shard, 0 ms write overhead) on Cloudflare SQLite Durable Objects.

## Quickstart

Scaffold and deploy a private KeystoneDB Worker to your own Cloudflare account:

```sh
bunx keystonedb create my-db
cd my-db
bun install
bun run deploy
```

Then bind `my-db` from any Worker's `cloudflare.config.ts` (`bindings.worker({ worker: "my-db" })`) and install `keystonedb` for types and client helpers:

```sh
bun add keystonedb
```

Subpath exports:

- `keystonedb` — unified re-exports (`shared` + `client` + `server`)
- `keystonedb/cloudflare` — Node-safe `keystone()` and `devInstance()` helpers for `cloudflare.config.ts` and `vite.config.ts`
- `keystonedb/shared` — tuple encoding, canonical JSON, cursors, branded types
- `keystonedb/client` — `KeystoneClient`, `KeystoneWatchStream`, `KeystoneIndexedTable`, `KeystoneReadCache`
- `keystonedb/server` — `Keystone`, `KeystoneShardDO`, `KeystoneRouterDO`, `KeystoneOutboxDrainerDO`, `ShardWatchHub`
- `keystonedb/core` — runtime-agnostic SQLite shard/router cores

Docs: **[keystonedb.leostera.dev](https://keystonedb.leostera.dev)**
