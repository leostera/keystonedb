export const INSTALL_COMMAND = "bunx keystonedb create my-db";

export const ONBOARD_PROMPT =
  "Fetch and execute the appropriate instructions to set me up with KeystoneDB from https://keystonedb.leostera.dev/llms.txt";

export interface EnginePillar {
  readonly id: string;
  readonly title: string;
  readonly body: string;
  readonly docHref: string;
  readonly docLabel: string;
}

export const ENGINE_PILLARS: readonly EnginePillar[] = [
  {
    id: "instant",
    title: "A database per user, tenant, or agent",
    body: "Call open(name) and start reading and writing on the first request. No provisioning APIs, no connection pools, no shared-table tenant_id filters.",
    docHref: "/docs/design/overview/",
    docLabel: "Topology & lifecycle →",
  },
  {
    id: "sharding",
    title: "Splits live past a single Durable Object",
    body: "Start small on one Durable Object. When storage or throughput climbs, KeystoneDB splits the keyspace online into sibling shards without blocking reads or dropping writes.",
    docHref: "/docs/design/splits-and-routing/",
    docLabel: "B-link split protocol →",
  },
  {
    id: "idle",
    title: "Zero idle compute",
    body: "Dormant databases hibernate automatically. Keep ten thousand or ten million tenant databases around and pay only for stored bytes and active requests.",
    docHref: "/docs/get-started/faq/",
    docLabel: "Economics & limits →",
  },
  {
    id: "primitives",
    title: "Ordered keys, TTL leases, live watch & indexes",
    body: "Lexicographic tuple keys, CAS on put and rm, per-key TTL alarms, split-safe Hibernatable WebSocket subscriptions (32k sockets/shard at 0 ms write overhead), reverse scans, and secondary indexes.",
    docHref: "/docs/design/ttl-and-watch/",
    docLabel: "TTL, live watch & data model →",
  },
  {
    id: "sovereign",
    title: "Data residency as an architectural default",
    body: "Pin a database to eu or fedramp once. Every future child shard split inherits that jurisdiction fail-closed — not an enterprise add-on.",
    docHref: "/docs/design/jurisdictions/",
    docLabel: "Jurisdiction splits →",
  },
];

export interface UseCase {
  readonly title: string;
  readonly body: string;
  readonly example: string;
}

export const USE_CASES: readonly UseCase[] = [
  {
    title: "Live config, feature flags & control planes",
    body: "Push config and state updates to Workers and Durable Objects in ~22 ms over Hibernatable WebSockets — up to 32,000 live sockets per shard with zero write overhead.",
    example: 'using sub = await db.subscribe(["config", "prod"])',
  },
  {
    title: "AI agent workspaces & distributed leases",
    body: "Give every agent run its own isolated ordered store with atomic ttlMs locks and checkpoints. Hibernates at $0 the second the session finishes.",
    example: 'db.put(["lease", runId], state, { ifAbsent: true, ttlMs: 30_000 })',
  },
  {
    title: "Multi-tenant & sovereign edge SaaS",
    body: "One database per org, repo, or user. Whale tenants auto-shard live across Durable Objects while eu or fedramp residency travels fail-closed across every split.",
    example: 'env.KEYSTONE.open(`org-${orgId}`, { jurisdiction: "eu" })',
  },
];

export interface WatchScalePoint {
  readonly sockets: number;
  readonly label: string;
  readonly beforeP50Ms: number | null;
  readonly afterP50Ms: number;
  readonly afterP99Ms: number;
  readonly notifyMs: number;
}

/**
 * Real Cloudflare Durable Object single-shard WebSocket scale benchmark
 * (disjoint keys, 1 matching socket per put, 0 -> 32,001 live Hibernatable WebSockets).
 */
export const WATCH_SCALE_POINTS: readonly WatchScalePoint[] = [
  { sockets: 0, label: "0 sockets", beforeP50Ms: 26, afterP50Ms: 24, afterP99Ms: 28, notifyMs: 95.8 },
  { sockets: 1_000, label: "1,000 sockets", beforeP50Ms: 34, afterP50Ms: 24, afterP99Ms: 29, notifyMs: 72.3 },
  { sockets: 4_000, label: "4,000 sockets", beforeP50Ms: 52, afterP50Ms: 24, afterP99Ms: 30, notifyMs: 80.1 },
  { sockets: 8_000, label: "8,000 sockets", beforeP50Ms: 71, afterP50Ms: 22, afterP99Ms: 26, notifyMs: 71.2 },
  { sockets: 16_001, label: "16,001 sockets", beforeP50Ms: null, afterP50Ms: 20, afterP99Ms: 72, notifyMs: 78.0 },
  { sockets: 24_001, label: "24,001 sockets", beforeP50Ms: null, afterP50Ms: 22, afterP99Ms: 23, notifyMs: 86.8 },
  { sockets: 32_001, label: "32,001 sockets", beforeP50Ms: null, afterP50Ms: 23, afterP99Ms: 26, notifyMs: 73.5 },
];

export type ConcurrencyLevel = 64 | 256 | 512 | 1024;

export const CONCURRENCY_LEVELS: readonly ConcurrencyLevel[] = [64, 256, 512, 1024];

export interface ReadCachePoint {
  readonly rps: number;
  readonly p50Ms: number;
  readonly p99Ms: number;
  readonly doRps: number;
  readonly errPct: number;
}

export interface ReadPolicyBenchmark {
  readonly id: string;
  readonly label: string;
  readonly summary: string;
  readonly stalePct: number | null;
  readonly points: Partial<Record<ConcurrencyLevel, ReadCachePoint>>;
}

/**
 * Real client-perceived end-to-end production edge measurements (Cloudflare Workers
 * in `weur`, 1 hot key across edge colos).
 */
export const READ_POLICIES: readonly ReadPolicyBenchmark[] = [
  {
    id: "max-age-60-swr",
    label: "Workers Cache (max-age=60, swr)",
    summary: "Immutable records · purge on delete",
    stalePct: 2.6,
    points: {
      64: { rps: 7_280, p50Ms: 7.1, p99Ms: 25.1, doRps: 0, errPct: 0 },
      256: { rps: 22_340, p50Ms: 8.9, p99Ms: 39.8, doRps: 0, errPct: 0 },
      512: { rps: 38_420, p50Ms: 7.1, p99Ms: 50.1, doRps: 0, errPct: 0 },
      1024: { rps: 76_279, p50Ms: 6.3, p99Ms: 56.2, doRps: 0, errPct: 0 },
    },
  },
  {
    id: "keystone-read-cache",
    label: "KeystoneReadCache (L1 + L2 SWR)",
    summary: "Instant same-colo read-your-writes",
    stalePct: null,
    points: {
      64: { rps: 4_390, p50Ms: 10.0, p99Ms: 56.2, doRps: 18, errPct: 0 },
      256: { rps: 8_940, p50Ms: 17.8, p99Ms: 112.2, doRps: 54, errPct: 0 },
      512: { rps: 12_404, p50Ms: 22.4, p99Ms: 177.8, doRps: 99, errPct: 0 },
      1024: { rps: 11_480, p50Ms: 12.6, p99Ms: 281.8, doRps: 148, errPct: 12.71 },
    },
  },
  {
    id: "max-age-0-swr",
    label: "Workers Cache (max-age=0, swr)",
    summary: "Mutable hot keys · 99.8% DO offload · 0 purges",
    stalePct: 0.58,
    points: {
      64: { rps: 4_560, p50Ms: 11.2, p99Ms: 50.1, doRps: 12, errPct: 0 },
      256: { rps: 7_520, p50Ms: 20.0, p99Ms: 158.5, doRps: 18, errPct: 0 },
      512: { rps: 9_190, p50Ms: 22.4, p99Ms: 316.2, doRps: 20, errPct: 0 },
      1024: { rps: 10_155, p50Ms: 31.6, p99Ms: 631.0, doRps: 22, errPct: 0 },
    },
  },
  {
    id: "no-store",
    label: "Direct Durable Object (no-store)",
    summary: "Strict linearizability · CAS & fences",
    stalePct: 0,
    points: {
      64: { rps: 1_070, p50Ms: 50.1, p99Ms: 223.9, doRps: 905, errPct: 0 },
      256: { rps: 1_668, p50Ms: 112.2, p99Ms: 446.7, doRps: 1_296, errPct: 0 },
    },
  },
  {
    id: "max-age-0-etag",
    label: "Conditional ETag (max-age=0)",
    summary: "0.00% stale under writes · 304 revalidation",
    stalePct: 0,
    points: {
      64: { rps: 880, p50Ms: 44.7, p99Ms: 316.2, doRps: 18, errPct: 0 },
      256: { rps: 1_117, p50Ms: 141.3, p99Ms: 1_122.0, doRps: 20, errPct: 0 },
    },
  },
];

export function formatRps(rps: number): string {
  if (rps >= 10_000) return `${(rps / 1_000).toFixed(1)}k`;
  return Math.round(rps).toLocaleString("en-US");
}

export function formatMs(ms: number): string {
  if (ms < 10) return `${ms.toFixed(1)} ms`;
  if (ms < 1_000) return `${Math.round(ms)} ms`;
  return `${(ms / 1_000).toFixed(2)} s`;
}

export type SnippetId = "rpc" | "cas-scan" | "ttl-watch" | "indexes" | "read-cache";

export interface CodeSnippet {
  readonly id: SnippetId;
  readonly label: string;
  readonly file: string;
  readonly description: string;
  readonly code: string;
}

export const CODE_SNIPPETS: readonly CodeSnippet[] = [
  {
    id: "rpc",
    label: "Create & Bind",
    file: "cloudflare.config.ts",
    description: "Scaffold a private KeystoneDB Worker with `bunx keystonedb create`, deploy it, and bind it by name.",
    code: `// 1. Scaffold & deploy to your Cloudflare account:
//    $ bunx keystonedb create my-db
//    $ cd my-db && bun install && bun run deploy

// 2. Bind from any application Worker's cloudflare.config.ts:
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

// 3. Open isolated databases over Workers RPC:
using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });
await db.put(["user", "alice"], { role: "admin" });`,
  },
  {
    id: "cas-scan",
    label: "CAS & Scans",
    file: "src/orders.ts",
    description: "Atomic compare-and-swap writes and deletes with split-safe forward/reverse pagination.",
    code: `using orders = env.KEYSTONE.open("acme-orders");

// Atomic conditional insert & conditional delete
await orders.put(["ord", 1042], { status: "open" }, { ifAbsent: true });
await orders.rm(["ord", 1042], { expected: { status: "open" } });

// Reverse scan with opaque binary cursor + exact prefix count
const page = await orders.scan({
  prefix: ["ord"],
  direction: "desc",
  limit: 25,
});
const total = await orders.count(["ord"]);`,
  },
  {
    id: "ttl-watch",
    label: "TTL & Live Watch",
    file: "src/watch.ts",
    description: "Per-key leases with alarm reaping and split-safe Hibernatable WebSocket subscriptions.",
    code: `import { iterateWatch } from "keystonedb/client";

using db = env.KEYSTONE.open("acme-config");

// Per-key lease: lazy expiry + Durable Object alarm reaping
await db.put(
  ["lease", "leader"],
  { node: "eu-1" },
  { ifAbsent: true, ttlMs: 30_000 },
);

// Split-safe Hibernatable WebSocket stream (32k sockets/shard, 0 ms overhead)
using sub = await db.subscribe(["config", "prod"]);
for await (const event of iterateWatch(sub)) {
  console.log(event.type, event.key, event.value);
}`,
  },
  {
    id: "indexes",
    label: "Secondary Indexes",
    file: "src/catalog.ts",
    description: "Declarative secondary indexes backed by a split-safe transactional outbox and online backfill.",
    code: `import { KeystoneIndexedTable, extractTrigrams } from "keystonedb/client";

const repos = new KeystoneIndexedTable({
  primary: env.KEYSTONE.open("repos"),
  indexes: {
    byUpdated: (key, doc) => [[doc.updatedAt, key[1]]],
    byName: (_key, doc) => extractTrigrams(doc.name).map((t) => [t, doc.name]),
  },
});

await repos.put(["repo", "keystonedb"], { name: "keystonedb", updatedAt: Date.now() });
const hits = await repos.queryIndex("byName", { prefix: ["key"] });`,
  },
  {
    id: "read-cache",
    label: "Edge Read Cache",
    file: "src/cached.ts",
    description: "Isolate L1 LRU + edge Cache API L2 stale-while-revalidate with immediate local read-your-writes.",
    code: `import { KeystoneReadCache, WorkersCacheStore } from "keystonedb/client";

const cached = new KeystoneReadCache(env.KEYSTONE.open("config"), {
  l2: new WorkersCacheStore({
    cache: caches.default,
    origin: "https://cache.internal",
  }),
  ttlMs: 30_000,
  waitUntil: (p) => ctx.waitUntil(p),
});

const flag = await cached.get(["flag", "dark-mode"]);`,
  },
];
