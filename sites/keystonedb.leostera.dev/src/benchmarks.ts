export const INSTALL_COMMAND = "bun add keystonedb";

export const HERO_CODE = `// Spins up on first call · $0 idle compute · splits live when hot
using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

await db.put(["user", "alice"], { role: "admin" }, { ifAbsent: true });
const page = await db.scan({ prefix: ["user"], direction: "desc", limit: 25 });`;

export interface EnginePillar {
  readonly title: string;
  readonly body: string;
}

export const ENGINE_PILLARS: readonly EnginePillar[] = [
  {
    title: "Instant database per user, tenant, or agent",
    body: "Call open(name) and get an isolated edge database on the very first request. No provisioning APIs, no connection pools, no tenant_id WHERE clauses.",
  },
  {
    title: "Scales past a single Durable Object",
    body: "Start on one DO. When storage or throughput grows, KeystoneDB splits the keyspace live across shards without blocking reads or dropping writes.",
  },
  {
    title: "Zero idle compute",
    body: "Dormant databases hibernate automatically. Keep millions of user or agent databases around and pay only for stored bytes and active requests.",
  },
  {
    title: "Ordered keys, atomic writes, real queries",
    body: "Lexicographic tuple keys, compare-and-swap (put and rm), forward and reverse paginated scans, exact prefix counts, and split-safe secondary indexes.",
  },
  {
    title: "Sovereign & tunable at the edge",
    body: "Pin a database to eu or fedramp once — every future child split inherits it fail-closed. Read linearly from the shard, or layer edge SWR up to 76k RPS.",
  },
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
  readonly badge: string;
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
    badge: "Immutable / purge on delete",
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
    badge: "Same-colo RYW",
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
    badge: "99.8% DO offload · 0 purges",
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
    badge: "Linearizable",
    stalePct: 0,
    points: {
      64: { rps: 1_070, p50Ms: 50.1, p99Ms: 223.9, doRps: 905, errPct: 0 },
      256: { rps: 1_668, p50Ms: 112.2, p99Ms: 446.7, doRps: 1_296, errPct: 0 },
    },
  },
  {
    id: "max-age-0-etag",
    label: "Conditional ETag (max-age=0)",
    badge: "0.00% stale · 304",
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

export type SnippetId = "rpc" | "cas-scan" | "indexes" | "read-cache";

export interface CodeSnippet {
  readonly id: SnippetId;
  readonly label: string;
  readonly file: string;
  readonly code: string;
}

export const CODE_SNIPPETS: readonly CodeSnippet[] = [
  {
    id: "rpc",
    label: "Workers RPC",
    file: "src/index.ts",
    code: `import { Keystone, KeystoneShardDO, KeystoneRouterDO, KeystoneOutboxDrainerDO } from "keystonedb/server";
export { Keystone, KeystoneShardDO, KeystoneRouterDO, KeystoneOutboxDrainerDO };

// From any Worker with a service binding to Keystone:
using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });
await db.put(["user", "alice"], { role: "admin" });
const got = await db.get(["user", "alice"]);`,
  },
  {
    id: "cas-scan",
    label: "CAS & Scans",
    file: "src/orders.ts",
    code: `using orders = env.KEYSTONE.open("acme-orders");

// Atomic compare-and-swap insert & conditional delete
await orders.put(["ord", 1042], { status: "open" }, { ifAbsent: true });
await orders.rm(["ord", 1042], { expected: { status: "open" } });

// Split-safe reverse scan with binary cursor + exact prefix count
const page = await orders.scan({ prefix: ["ord"], direction: "desc", limit: 25 });
const total = await orders.count(["ord"]);`,
  },
  {
    id: "indexes",
    label: "Secondary Indexes",
    file: "src/catalog.ts",
    code: `import { KeystoneIndexedTable, extractTrigrams } from "keystonedb/client";

const repos = new KeystoneIndexedTable({
  primary: env.KEYSTONE.open("repos"),
  indexes: {
    byUpdated: (key, doc) => [[doc.updatedAt, key[1]]],
    byName: (_key, doc) => extractTrigrams(doc.name).map((tri) => [tri, doc.name]),
  },
});

await repos.put(["repo", "keystonedb"], { name: "keystonedb", updatedAt: Date.now() });
const hits = await repos.queryIndex("byName", { prefix: ["key"] });`,
  },
  {
    id: "read-cache",
    label: "Edge Read Cache",
    file: "src/cached.ts",
    code: `import { KeystoneReadCache, WorkersCacheStore } from "keystonedb/client";

const cached = new KeystoneReadCache(env.KEYSTONE.open("config"), {
  l2: new WorkersCacheStore({ cache: caches.default, origin: "https://cache.internal" }),
  ttlMs: 30_000,
  waitUntil: (p) => ctx.waitUntil(p),
});

// Serves from isolate L1 / edge Cache API; immediate local RYW on put/rm
const flag = await cached.get(["flag", "dark-mode"]);`,
  },
];
