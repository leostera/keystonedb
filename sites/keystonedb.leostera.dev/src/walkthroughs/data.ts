export type NodeKind = "worker" | "cache" | "do" | "storage" | "router";

export interface DiagramNode {
  readonly id: string;
  readonly label: string;
  readonly sublabel: string;
  readonly kind: NodeKind;
  readonly x: number;
  readonly y: number;
  readonly w: number;
  readonly h: number;
}

export interface DiagramEdge {
  readonly id: string;
  readonly from: string;
  readonly to: string;
  readonly label: string;
  readonly dashed?: boolean;
  /** Optional curve offset for parallel or return arrows */
  readonly curve?: number;
}

export interface WalkthroughStep {
  readonly title: string;
  readonly description: string;
  readonly status: "normal" | "warn" | "recover" | "done";
  readonly activeNodes: readonly string[];
  readonly activeEdges: readonly string[];
  readonly durable: string;
  readonly volatile: string;
  /** 1-based inclusive line range in sourceCode */
  readonly lines: readonly [number, number];
}

export interface WalkthroughScenario {
  readonly id: string;
  readonly title: string;
  readonly steps: readonly WalkthroughStep[];
}

export interface WalkthroughModel {
  readonly id: "overview" | "live-split" | "secondary-indexes" | "namespace-delete";
  readonly title: string;
  readonly summary: string;
  readonly width: number;
  readonly height: number;
  readonly nodes: readonly DiagramNode[];
  readonly edges: readonly DiagramEdge[];
  readonly sourceFile: string;
  readonly sourceUrl: string;
  readonly sourceCode: string;
  readonly scenarios: readonly WalkthroughScenario[];
}

export const WALKTHROUGHS: Record<WalkthroughModel["id"], WalkthroughModel> = {
  overview: {
    id: "overview",
    title: "Request routing & stale-cache recovery",
    summary:
      "Most requests take one RPC straight from your Worker to the owning shard. When a shard splits in the background, stale isolates follow a single MOVED hint and heal their route cache automatically.",
    width: 780,
    height: 360,
    nodes: [
      { id: "worker", label: "Caller Worker", sublabel: "env.KEYSTONE.open(table)", kind: "worker", x: 24, y: 84, w: 184, h: 66 },
      { id: "cache", label: "IsolateRouteCache", sublabel: "In-memory LRU · 1,024 tables", kind: "cache", x: 24, y: 256, w: 184, h: 66 },
      { id: "left", label: "KeystoneShardDO (s0)", sublabel: 'owns [−∞, "m") · SQLite', kind: "do", x: 288, y: 84, w: 192, h: 66 },
      { id: "right", label: "KeystoneShardDO (s1)", sublabel: 'owns ["m", +∞) · SQLite', kind: "do", x: 564, y: 84, w: 192, h: 66 },
      { id: "router", label: "KeystoneRouterDO", sublabel: "Monotonic routes & stats", kind: "router", x: 404, y: 256, w: 214, h: 66 },
    ],
    edges: [
      { id: "w-cache", from: "worker", to: "cache", label: "lookup(key)" },
      { id: "w-left", from: "worker", to: "left", label: "get / put", curve: -24 },
      { id: "left-w", from: "left", to: "worker", label: 'MOVED(s1, "m")', dashed: true, curve: -34 },
      { id: "left-right", from: "left", to: "right", label: "right-link" },
      { id: "w-right", from: "worker", to: "right", label: "retry on s1", curve: -128 },
      { id: "w-router", from: "worker", to: "router", label: "snapshot() after 2 hops", dashed: true },
      { id: "left-router", from: "left", to: "router", label: "SplitNotice", dashed: true },
    ],
    sourceFile: "packages/client/src/client.ts",
    sourceUrl: "https://github.com/leostera/keystonedb/blob/main/packages/client/src/client.ts",
    sourceCode: `// Open an isolated database over Workers RPC
using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

// 1. Resolve key against the per-isolate route cache
let shardId = cache.lookup(encodedKey);
let movedHops = 0;

while (movedHops <= config.maxHops) {
  // 2. Send the RPC directly to the owning shard Durable Object
  const res = await getShard(shardId).get(encodedKey);

  if (res.ok) {
    return res.found ? { found: true, value: decode(res.value) } : { found: false };
  }

  if (res.code === "MOVED") {
    // 3. Teach the local isolate cache the new split boundary immediately
    cache.learn(res.splitKey, res.rightShardId);
    shardId = res.rightShardId;
    movedHops += 1;

    // 4. After 2 MOVED hops, coalesce one router snapshot across concurrent callers
    if (movedHops === 2) {
      await cache.refreshFromRouter(() => router.snapshot());
      shardId = cache.lookup(encodedKey);
    }
    continue;
  }
}`,
    scenarios: [
      {
        id: "warm-read",
        title: "Warm fast path (1 RPC)",
        steps: [
          {
            title: "Lookup owning shard in memory",
            description:
              "Your Worker calls db.get([\"user\", \"alice\"]). KeystoneClient binary-searches the per-isolate route cache in microseconds — no network hop to any router.",
            status: "normal",
            activeNodes: ["worker", "cache"],
            activeEdges: ["w-cache"],
            durable: "s0 owns [−∞, \"m\") and s1 owns [\"m\", +∞).",
            volatile: "Isolate cache holds [−∞ → s0, \"m\" → s1].",
            lines: [2, 5],
          },
          {
            title: "Direct RPC to the owning Durable Object",
            description:
              "KeystoneClient sends get() directly to s0 over Workers RPC. s0 reads the row from its local SQLite B-tree and replies immediately with linearizable consistency.",
            status: "done",
            activeNodes: ["worker", "left"],
            activeEdges: ["w-left"],
            durable: "Row [\"user\", \"alice\"] read directly from s0's SQLite B-tree.",
            volatile: "Single RPC complete; router DO was never touched.",
            lines: [8, 14],
          },
        ],
      },
      {
        id: "stale-moved",
        title: "Stale isolate self-heals after a split",
        steps: [
          {
            title: "Stale isolate routes to s0",
            description:
              "Suppose s0 split at \"m\" into s1 while this Worker isolate was cold or still held an older route table. The isolate sends get([\"user\", \"zoe\"]) to s0.",
            status: "warn",
            activeNodes: ["worker", "cache", "left"],
            activeEdges: ["w-cache", "w-left"],
            durable: "s0 narrowed to [−∞, \"m\") with right-link → s1; s1 holds [\"user\", \"zoe\"].",
            volatile: "Isolate cache only knows [−∞ → s0].",
            lines: [5, 10],
          },
          {
            title: "s0 replies with MOVED(s1, \"m\")",
            description:
              "s0 sees \"zoe\" >= its upper bound \"m\". Instead of failing or proxying, it returns a lightweight MOVED hint naming its right sibling s1 and the split boundary \"m\".",
            status: "recover",
            activeNodes: ["left", "worker", "right"],
            activeEdges: ["left-w", "left-right"],
            durable: "No disk writes needed; s0's right-link pointer is immutable.",
            volatile: "Client receives { code: \"MOVED\", splitKey: \"m\", rightShardId: \"s1\" }.",
            lines: [16, 20],
          },
          {
            title: "Cache learns boundary & retries on s1",
            description:
              "KeystoneClient inserts \"m\" → s1 into its local isolate cache and retries directly on s1. Every subsequent request from this isolate hits s1 in 1 RPC.",
            status: "done",
            activeNodes: ["worker", "cache", "right"],
            activeEdges: ["w-cache", "w-right"],
            durable: "s1 serves [\"user\", \"zoe\"] linearly.",
            volatile: "Isolate cache healed: [−∞ → s0, \"m\" → s1].",
            lines: [17, 20],
          },
          {
            title: "Coalesced router refresh after 2 hops",
            description:
              "If a table split many times while an isolate was asleep, 2 consecutive MOVED hops trigger a single coalesced snapshot() from KeystoneRouterDO so all concurrent callers jump straight to the latest routes.",
            status: "done",
            activeNodes: ["worker", "router", "cache"],
            activeEdges: ["w-router", "left-router"],
            durable: "KeystoneRouterDO stores the monotonic union of all split boundaries.",
            volatile: "All concurrent requests in the isolate share one in-flight snapshot RPC.",
            lines: [22, 26],
          },
        ],
      },
    ],
  },

  "live-split": {
    id: "live-split",
    title: "3-phase Lehman-Yao live shard split",
    summary:
      "When a shard grows past its size or RPS limit, KeystoneDB splits it into two Durable Objects without blocking reads. Step through the happy path and see how a crash mid-copy recovers cleanly.",
    width: 780,
    height: 360,
    nodes: [
      { id: "client", label: "KeystoneClient", sublabel: "Retries OVERLOADED & MOVED", kind: "worker", x: 18, y: 176, w: 176, h: 66 },
      { id: "left", label: "Left Shard (s0)", sublabel: "active → splitting → active", kind: "do", x: 274, y: 92, w: 182, h: 66 },
      { id: "right", label: "New Sibling (s1)", sublabel: "uninitialized → active", kind: "do", x: 580, y: 92, w: 182, h: 66 },
      { id: "router", label: "KeystoneRouterDO", sublabel: "Monotonic route table", kind: "router", x: 416, y: 264, w: 204, h: 64 },
    ],
    edges: [
      { id: "c-left", from: "client", to: "left", label: "reads / writes" },
      { id: "left-right", from: "left", to: "right", label: "copy [mid, hi)", curve: -26 },
      { id: "right-left", from: "right", to: "left", label: "ack / timeout", dashed: true, curve: -34 },
      { id: "left-router", from: "left", to: "router", label: "SplitNotice(s1, mid)", dashed: true },
      { id: "c-right", from: "client", to: "right", label: "post-commit writes", curve: -148 },
    ],
    sourceFile: "packages/server/src/shard-core.ts",
    sourceUrl: "https://github.com/leostera/keystonedb/blob/main/packages/server/src/shard-core.ts",
    sourceCode: `// Phase 1: Freeze writes on [mid, hi) while reads stay completely live
const payload = leftShard.beginSplit(rightShardId, splitKey);
if (payload === null) return { split: false };

try {
  // Phase 2: Idempotent copy of upper KV + outbox rows + jurisdiction to R
  const copied = await rightStub.applySplitCopy(toWireSplitCopyPayload(payload));
  if (!copied.ok) {
    leftShard.abortSplit();
    return { split: false };
  }
} catch (err) {
  // Network timeout or R unreachable: unfreeze writes with zero data loss
  leftShard.abortSplit();
  throw err;
}

// Phase 3: Atomic SQLite cutover — delete [mid, hi), set hi = mid & rightLink = R
const notice = leftShard.commitSplit();

// Notify router asynchronously (never on the write commit critical path)
ctx.waitUntil(routerStub.applyNotice(toWireSplitNotice(notice)));`,
    scenarios: [
      {
        id: "happy-split",
        title: "Happy path: 3-phase split with zero read downtime",
        steps: [
          {
            title: "Phase 1 — beginSplit freezes writes on [mid, hi)",
            description:
              "s0 picks the byte-weighted median (or hot-key boundary) mid, persists its split intent, and transitions to status = \"splitting\". Reads across the whole range keep succeeding immediately; writes to [mid, hi) return OVERLOADED: SPLIT_IN_PROGRESS so clients retry.",
            status: "normal",
            activeNodes: ["left", "client"],
            activeEdges: ["c-left"],
            durable: "s0 stores split_intent = (s1, mid) and status = \"splitting\".",
            volatile: "KeystoneClient backs off briefly on writes to [mid, hi); reads never pause.",
            lines: [1, 3],
          },
          {
            title: "Phase 2 — applySplitCopy initializes s1 idempotently",
            description:
              "s0 sends all KV rows >= mid, all matching outbox entries, the Lamport version_clock, and its jurisdiction to s1. s1 writes them in one SQLite transaction and marks itself active.",
            status: "normal",
            activeNodes: ["left", "right"],
            activeEdges: ["left-right", "right-left"],
            durable: "s1 persists [mid, hi), outbox partition, and jurisdiction. Still unreachable by clients until s0 commits.",
            volatile: "Duplicate copy deliveries are idempotent; late copies after activation are rejected.",
            lines: [5, 11],
          },
          {
            title: "Phase 3 — commitSplit atomically cuts over ownership",
            description:
              "In a single SQLite transaction, s0 deletes rows >= mid, updates kvBytes, narrows hi = mid, records right_shard_id = s1, and returns to status = \"active\".",
            status: "done",
            activeNodes: ["left", "right", "client"],
            activeEdges: ["left-right", "c-right"],
            durable: "s0 owns [lo, mid) with rightLink → s1; s1 owns [mid, hi). Partition is exact.",
            volatile: "Any retried write to >= mid now receives MOVED(s1, mid) and commits on s1.",
            lines: [18, 19],
          },
          {
            title: "Async SplitNotice updates KeystoneRouterDO",
            description:
              "s0 pushes SplitNotice(mid, s1) to KeystoneRouterDO in the background. Because router notices are strictly monotonic, out-of-order or duplicate notices converge cleanly.",
            status: "done",
            activeNodes: ["left", "router"],
            activeEdges: ["left-router"],
            durable: "Router persists mid → s1 alongside all prior split boundaries.",
            volatile: "Fresh isolates learn the new layout in 1 snapshot RPC.",
            lines: [21, 22],
          },
        ],
      },
      {
        id: "crash-mid-copy",
        title: "Where a simpler design breaks: crash mid-copy",
        steps: [
          {
            title: "Copy RPC times out before s1 acknowledges",
            description:
              "Imagine a network partition or Durable Object restart interrupts applySplitCopy. Without a durable split intent + explicit commit gate, s0 wouldn't know whether s1 received the data or whether clients could already be writing to s1.",
            status: "warn",
            activeNodes: ["left", "right"],
            activeEdges: ["left-right"],
            durable: "s0 still owns 100% of [lo, hi) in SQLite; s0 has NOT narrowed hi or exposed rightLink.",
            volatile: "No client has ever been redirected to s1.",
            lines: [6, 15],
          },
          {
            title: "abortSplit() unfreezes writes cleanly",
            description:
              "s0 runs abortSplit() inside a transaction, clearing split_intent and restoring status = \"active\". Every single key remains intact on s0, and writes resume immediately with zero lost updates.",
            status: "recover",
            activeNodes: ["left", "client"],
            activeEdges: ["c-left"],
            durable: "s0 is active over [lo, hi) with all pre-split data untouched.",
            volatile: "Client retries succeed on s0; a future split picks a fresh sibling ID.",
            lines: [12, 15],
          },
        ],
      },
    ],
  },

  "secondary-indexes": {
    id: "secondary-indexes",
    title: "Split-safe transactional outbox & secondary indexes",
    summary:
      "Secondary indexes live in their own auto-sharding KeystoneDB tables. A transactional outbox with Lamport version fencing guarantees convergence even across live shard splits and out-of-order delivery.",
    width: 760,
    height: 300,
    nodes: [
      { id: "worker", label: "KeystoneIndexedTable", sublabel: "Caller Worker", kind: "worker", x: 20, y: 112, w: 176, h: 66 },
      { id: "primary", label: "Primary ShardDO", sublabel: "kv + keystone_outbox", kind: "do", x: 256, y: 36, w: 186, h: 66 },
      { id: "drainer", label: "OutboxDrainerDO", sublabel: "Generation-coalesced alarm", kind: "router", x: 256, y: 192, w: 186, h: 66 },
      { id: "index", label: "Index Table Shards", sublabel: "Version-fenced rows", kind: "storage", x: 526, y: 112, w: 206, h: 66 },
    ],
    edges: [
      { id: "w-pri", from: "worker", to: "primary", label: "put(..., recordOutbox)" },
      { id: "pri-drain", from: "primary", to: "drainer", label: "wake(gen++)", dashed: true },
      { id: "drain-pri", from: "drainer", to: "primary", label: "read & ackOutbox", curve: 34 },
      { id: "drain-idx", from: "drainer", to: "index", label: "apply if v > storedV" },
      { id: "w-idx", from: "worker", to: "index", label: "queryIndex(prefix)", dashed: true, curve: -44 },
    ],
    sourceFile: "packages/client/src/indexed-table.ts",
    sourceUrl: "https://github.com/leostera/keystonedb/blob/main/packages/client/src/indexed-table.ts",
    sourceCode: `// 1. Primary write atomically appends kv + keystone_outbox with Lamport version
const written = await primary.put(key, doc, { recordOutbox: true });

// 2. Outbox drainer reads unacked entries from each primary shard
const batch = await shard.readOutbox(limit);

// 3. Apply-before-ack: update secondary index rows fenced by Lamport version
for (const entry of batch.entries) {
  await applyVersionFencedIndexUpdate(indexTable, entry);
}

// 4. Only acknowledge the outbox sequence AFTER all index writes succeed
await shard.ackOutbox(batch.lastSeq);`,
    scenarios: [
      {
        id: "outbox-drain",
        title: "Transactional write → coalesced drain → fenced apply",
        steps: [
          {
            title: "Atomic KV + outbox append with Lamport version",
            description:
              "primary.put() writes the KV row and appends an entry to keystone_outbox in the same SQLite transaction, stamped with a shard-monotonic version_clock.",
            status: "normal",
            activeNodes: ["worker", "primary"],
            activeEdges: ["w-pri"],
            durable: "Both KV row and outbox(seq, key, value, version) commit atomically.",
            volatile: "Shard wakes KeystoneOutboxDrainerDO with an incremented generation counter.",
            lines: [1, 2],
          },
          {
            title: "Drainer applies version-fenced index writes first",
            description:
              "KeystoneOutboxDrainerDO reads the batch and applies each entry to the secondary index table. Each index row records the Lamport version that wrote it, ignoring any stale replay with v <= storedVersion.",
            status: "normal",
            activeNodes: ["drainer", "primary", "index"],
            activeEdges: ["pri-drain", "drain-idx"],
            durable: "Index rows updated with version = v; outbox entries still unacked in case of crash.",
            volatile: "Drainer coalesces concurrent wakeups into one alarm loop.",
            lines: [4, 10],
          },
          {
            title: "Acknowledge outbox only after index writes commit",
            description:
              "Once every index write in the batch succeeds, the drainer calls ackOutbox(lastSeq). Primary deletes those outbox rows and the drainer returns to $0 idle hibernation.",
            status: "done",
            activeNodes: ["drainer", "primary", "worker", "index"],
            activeEdges: ["drain-pri", "w-idx"],
            durable: "Outbox drained; index matches primary projection.",
            volatile: "Drainer sleeps with zero active alarms.",
            lines: [12, 13],
          },
        ],
      },
      {
        id: "outbox-backpressure",
        title: "What happens when an index write fails",
        steps: [
          {
            title: "Index write throws before ackOutbox",
            description:
              "If the index table is temporarily overloaded, applyVersionFencedIndexUpdate throws. Because ackOutbox() is never called on failure, zero events are lost.",
            status: "warn",
            activeNodes: ["drainer", "index"],
            activeEdges: ["drain-idx"],
            durable: "All unacked entries remain safely persisted in primary's keystone_outbox.",
            volatile: "Drainer schedules an alarm retry with backoff.",
            lines: [7, 10],
          },
          {
            title: "Bounded backpressure protects the primary shard",
            description:
              "If unacked outbox rows reach maxOutboxRows (default 10,000), new mutating writes fail closed with OVERLOADED: OUTBOX_BACKPRESSURE without corrupting KV or dropping events.",
            status: "recover",
            activeNodes: ["worker", "primary"],
            activeEdges: ["w-pri"],
            durable: "Primary storage stays bounded; zero dropped outbox entries.",
            volatile: "Once the index recovers, draining clears the queue and writes resume.",
            lines: [1, 2],
          },
        ],
      },
    ],
  },

  "namespace-delete": {
    id: "namespace-delete",
    title: "Lock-free Dekker namespace deletion fence",
    summary:
      "Deleting an entire tenant while concurrent requests may still create child resources does not require two-phase commit. Write-then-read ordering (Dekker's protocol) guarantees no orphaned child can survive.",
    width: 760,
    height: 280,
    nodes: [
      { id: "deleter", label: "Delete Worker", sublabel: "Tearing down namespace", kind: "worker", x: 24, y: 36, w: 180, h: 66 },
      { id: "creator", label: "Create Worker", sublabel: "Racing child insert", kind: "worker", x: 24, y: 176, w: 180, h: 66 },
      { id: "ns", label: "Namespace Table", sublabel: "status + generation g", kind: "do", x: 340, y: 36, w: 204, h: 66 },
      { id: "data", label: "Tenant Data Table", sublabel: "Child rows tagged with g", kind: "storage", x: 340, y: 176, w: 204, h: 66 },
    ],
    edges: [
      { id: "del-ns", from: "deleter", to: "ns", label: '1. CAS "active" → "deleting"' },
      { id: "del-data", from: "deleter", to: "data", label: "2. scan & rm all children" },
      { id: "cre-data", from: "creator", to: "data", label: "1. put child (gen = g)" },
      { id: "cre-ns", from: "creator", to: "ns", label: "2. re-read namespace", dashed: true },
      { id: "cre-rb", from: "creator", to: "data", label: "3. CAS rm rollback", dashed: true, curve: 36 },
    ],
    sourceFile: "spec/keystone-dekker-fence.spock",
    sourceUrl: "https://github.com/leostera/keystonedb/blob/main/spec/keystone-dekker-fence.spock",
    sourceCode: `// Delete path: fence namespace FIRST, then sweep children
await nsTable.put(
  ["ns", tenant],
  { status: "deleting", gen: g + 1 },
  { expected: { status: "active", gen: g } },
);
await sweepAllChildren(tenantTable);

// Concurrent create path: insert child FIRST, then re-read namespace
await tenantTable.put(["repo", name], { gen: g }, { ifAbsent: true });
const ns = await nsTable.get(["ns", tenant]);

if (!ns.found || ns.value.status !== "active" || ns.value.gen !== g) {
  // Namespace moved to deleting — roll back our child via CAS rm
  await tenantTable.rm(["repo", name], { expected: { gen: g } });
  return { ok: false, reason: "NAMESPACE_DELETING" };
}`,
    scenarios: [
      {
        id: "concurrent-race",
        title: "Concurrent create racing a namespace delete",
        steps: [
          {
            title: "Deleter flips namespace status to \"deleting\"",
            description:
              "Before touching any child rows, the delete path atomically CASes the namespace record from \"active\" (gen g) to \"deleting\" (gen g + 1).",
            status: "normal",
            activeNodes: ["deleter", "ns"],
            activeEdges: ["del-ns"],
            durable: "Namespace record durably set to { status: \"deleting\", gen: g + 1 }.",
            volatile: "Delete worker begins scanning tenant data to sweep existing rows.",
            lines: [1, 6],
          },
          {
            title: "Racing creator inserts child row, then re-reads namespace",
            description:
              "A concurrent create request that read \"active\" earlier inserts its child row tagged with generation g, then immediately re-reads the namespace record.",
            status: "warn",
            activeNodes: ["creator", "data", "ns"],
            activeEdges: ["cre-data", "cre-ns"],
            durable: "Child row exists briefly with gen = g; namespace is already \"deleting\".",
            volatile: "Creator sees status !== \"active\" on the re-read.",
            lines: [9, 11],
          },
          {
            title: "Creator rolls back via CAS rm — zero orphans possible",
            description:
              "Either the deleter's sweep sees and deletes the child, or the creator's re-read sees \"deleting\" and deletes its own child with CAS rm. By Dekker's invariant, at least one side always observes the other's write.",
            status: "done",
            activeNodes: ["creator", "data", "deleter"],
            activeEdges: ["cre-rb", "del-data"],
            durable: "Tenant table is completely empty; zero orphaned live rows.",
            volatile: "No distributed locks or 2PC coordinator required.",
            lines: [13, 17],
          },
        ],
      },
    ],
  },
};
