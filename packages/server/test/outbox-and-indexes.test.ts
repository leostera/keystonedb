import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  KeystoneClient,
  KeystoneIndexedTable,
  extractTrigrams,
  IsolateRouteCache,
} from "@keystonedb/client";
import {
  LamportVersion,
  ShardId,
  TableName,
  type OutboxSeq,
  Cursor,
  EncodedValue,
  OrderedTerm,
  toWireCountRangeResult,
  toWireGetResult,
  toWireOutboxEntry,
  toWirePutResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type JsonObject,
  type JsonValue,
  type SqlValue,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneRouterCore, KeystoneShardCore } from "../src/core.ts";

function createSqliteHost(): {
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((binding) =>
        binding instanceof ArrayBuffer ? new Uint8Array(binding) : binding,
      );
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error("Expected 1 row");
          return first;
        },
      };
    },
  };
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const result = fn();
        db.exec("COMMIT");
        return result;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
  return { sql, tx };
}

class LocalKeystoneTableCluster {
  readonly shards = new Map<string, KeystoneShardCore>();
  readonly router: KeystoneRouterCore;
  private readonly tableName: string;
  private nextId = 1;

  constructor(tableName: string) {
    this.tableName = tableName;
    const rootHost = createSqliteHost();
    const root = new KeystoneShardCore(ShardId.parse("shard-0"), rootHost.sql, rootHost.tx);
    root.initRoot(TableName.parse(tableName));
    this.shards.set("shard-0", root);

    const routerHost = createSqliteHost();
    this.router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);
  }

  createClient(): KeystoneClient {
    return new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache: new IsolateRouteCache(ShardId.parse("shard-0")),
      router: {
        snapshot: async () => this.router.snapshot().map(toWireRouteEntry),
      },
      getShard: (shardId) => {
        const core = this.shards.get(shardId);
        if (core === undefined) throw new Error(`Unknown shard ${shardId}`);
        return {
          put: async (key, value, expected, _issuedAt, recordOutbox) =>
            toWirePutResult(
              core.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
                recordOutbox !== undefined ? { recordOutbox } : undefined,
              ),
            ),
          get: async (key) => toWireGetResult(core.get(OrderedTerm.parse(key))),
          rm: async (key, expected, _issuedAt, recordOutbox) =>
            toWireRmResult(
              core.rm(
                OrderedTerm.parse(key),
                expected !== undefined ? EncodedValue.parse(expected) : undefined,
                recordOutbox !== undefined ? { recordOutbox } : undefined,
              ),
            ),
          scanPage: async (cursor, endBound, limit) =>
            toWireScanPageResult(
              core.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
              ),
            ),
          countRange: async (cursor, endBound) =>
            toWireCountRangeResult(
              core.countRange(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
              ),
            ),
        };
      },
    });
  }

  splitShard(shardId: string): string | null {
    const left = this.shards.get(shardId);
    if (left === undefined) return null;
    const rightId = `shard-${this.nextId++}`;
    const payload = left.beginSplit(ShardId.parse(rightId));
    if (payload === null) return null;

    const rightHost = createSqliteHost();
    const right = new KeystoneShardCore(ShardId.parse(rightId), rightHost.sql, rightHost.tx);
    right.applySplitCopy(payload, this.tableName);
    this.shards.set(rightId, right);

    const notice = left.commitSplit(ShardId.parse(rightId));
    if (notice === null) return null;
    this.router.applyNotice(notice);
    return rightId;
  }

  listShardIds(): readonly ShardId[] {
    return [...this.shards.keys()].map((id) => ShardId.parse(id));
  }

  outboxStub(shardId: ShardId) {
    const core = this.shards.get(shardId);
    if (core === undefined) throw new Error(`Unknown shard ${shardId}`);
    return {
      readOutbox: async (limit?: number) => core.readOutbox(limit).map(toWireOutboxEntry),
      ackOutbox: async (seqs: readonly OutboxSeq[]) => core.ackOutbox(seqs),
    };
  }
}

interface RepoRow extends JsonObject {
  readonly name: string;
  readonly createdAt: number;
  readonly status: string;
}

function isJsonObj(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseRepoRow(value: JsonValue): RepoRow | null {
  if (!isJsonObj(value)) return null;
  const name = value["name"];
  const createdAt = value["createdAt"];
  const status = value["status"];
  if (typeof name !== "string" || typeof createdAt !== "number" || typeof status !== "string") {
    return null;
  }
  return { name, createdAt, status };
}

function createRepoIndexedTable(
  primaryCluster: LocalKeystoneTableCluster,
  options: { readonly syncFastPath?: boolean } = {},
) {
  const indexClusters = new Map<string, LocalKeystoneTableCluster>();
  const primaryClient = primaryCluster.createClient();
  return new KeystoneIndexedTable({
    name: "acct-1",
    primary: primaryClient,
    openIndexTable: (indexName) => {
      let cluster = indexClusters.get(indexName);
      if (cluster === undefined) {
        cluster = new LocalKeystoneTableCluster(indexName);
        indexClusters.set(indexName, cluster);
      }
      return cluster.createClient();
    },
    syncFastPath: options.syncFastPath ?? true,
    listShards: async () => primaryCluster.listShardIds(),
    shardOutbox: (shardId) => primaryCluster.outboxStub(shardId),
    indexes: {
      byCreated: {
        name: "byCreated",
        project: (primaryKey, value) => {
          const repo = parseRepoRow(value);
          if (repo === null || repo.status !== "ready") return [];
          const ns = String(primaryKey[1] ?? "default");
          return [{ key: [ns, repo.createdAt, repo.name], value }];
        },
      },
      byTrigram: {
        name: "byTrigram",
        project: (primaryKey, value) => {
          const repo = parseRepoRow(value);
          if (repo === null || repo.status !== "ready") return [];
          const ns = String(primaryKey[1] ?? "default");
          return extractTrigrams(repo.name).map((gram) => ({
            key: [ns, gram, repo.name],
            value: { name: repo.name, createdAt: repo.createdAt },
          }));
        },
      },
    },
  });
}

describe("Step 6: Split-Safe keystone_outbox + Declarative Secondary Indexes (KeystoneIndexedTable)", () => {
  test("extractTrigrams deduplicates lowercase 3-grams and handles short strings", () => {
    expect(extractTrigrams("Keystone89")).toEqual([
      "key",
      "eys",
      "yst",
      "sto",
      "ton",
      "one",
      "ne8",
      "e89",
    ]);
    expect(extractTrigrams("ab")).toEqual(["ab"]);
    expect(extractTrigrams("   ")).toEqual([]);
  });

  test("1-shard sync fast path gives immediate strong RYW across byCreated and byTrigram", async () => {
    const cluster = new LocalKeystoneTableCluster("acct-small");
    const table = createRepoIndexedTable(cluster, { syncFastPath: true });
    await table.markIndexReady("byCreated");
    await table.markIndexReady("byTrigram");

    // Creating status is filtered out by projection
    await table.put(["repo", "prod", "alpha-service"], {
      name: "alpha-service",
      createdAt: 100,
      status: "creating",
    });
    expect((await table.queryIndex("byCreated", ["prod"])).entries).toEqual([]);

    // Transition to ready immediately indexes in both byCreated and byTrigram
    await table.put(["repo", "prod", "alpha-service"], {
      name: "alpha-service",
      createdAt: 100,
      status: "ready",
    });
    await table.put(["repo", "prod", "beta-worker"], {
      name: "beta-worker",
      createdAt: 200,
      status: "ready",
    });

    const byCreated = await table.queryIndex("byCreated", ["prod"]);
    expect(byCreated.entries.map((e) => e.indexKey)).toEqual([
      ["prod", 100, "alpha-service"],
      ["prod", 200, "beta-worker"],
    ]);

    const trigramHits = await table.queryIndex("byTrigram", ["prod", "ser"]);
    expect(trigramHits.entries.map((e) => e.primaryKey)).toEqual([
      ["repo", "prod", "alpha-service"],
    ]);

    // Delete removes from both secondary indexes immediately
    await table.rm(["repo", "prod", "alpha-service"]);
    expect((await table.queryIndex("byCreated", ["prod"])).entries.map((e) => e.indexKey)).toEqual([
      ["prod", 200, "beta-worker"],
    ]);
    expect((await table.queryIndex("byTrigram", ["prod", "ser"])).entries).toEqual([]);
  });

  test("split partitions keystone_outbox by key, carries monotonic version_clock, and converges under out-of-order replay", async () => {
    const cluster = new LocalKeystoneTableCluster("acct-whale");
    const table = createRepoIndexedTable(cluster, { syncFastPath: false });
    await table.markIndexReady("byCreated");
    await table.markIndexReady("byTrigram");

    // Write 12 repos WITHOUT draining outbox yet
    for (let i = 0; i < 12; i++) {
      const name = `repo-${String(i).padStart(2, "0")}`;
      await table.put(["repo", "dev", name], {
        name,
        createdAt: 1_000 + i,
        status: "ready",
      });
    }

    // Split root twice BEFORE draining outbox -> outbox rows MUST partition cleanly to right shards!
    const right1 = cluster.splitShard("shard-0");
    expect(right1).not.toBeNull();
    const right2 = cluster.splitShard("shard-0");
    expect(right2).not.toBeNull();
    expect(cluster.shards.size).toBe(3);

    // Verify right shard inherited monotonic version_clock > 0 and owns its partitioned outbox rows
    const rightCore = cluster.shards.get(right1!);
    expect(rightCore?.versionClock()).toBeGreaterThanOrEqual(12);
    expect(rightCore?.readOutbox(100).length).toBeGreaterThan(0);

    // Mutate and delete keys on the right shard AFTER split -> versions strictly exceed pre-split versions!
    const updateRes = await table.put(["repo", "dev", "repo-10"], {
      name: "repo-10",
      createdAt: 9_999,
      status: "ready",
    });
    expect(updateRes.version).toBeGreaterThan(12);
    await table.rm(["repo", "dev", "repo-11"]);

    // Drain outbox across all 3 shards
    const drained = await table.drainOutbox();
    expect(drained.shardsVisited).toBe(3);
    expect(drained.eventsProcessed).toBe(14);
    expect(drained.eventsAcked).toBe(14);

    // Replay a STALE out-of-order v1 event for repo-10 and repo-11 -> fence MUST reject both!
    expect(
      await table.applyProjectionEvent(
        "byCreated",
        ["repo", "dev", "repo-10"],
        LamportVersion.parse(1),
        "put",
        {
          name: "repo-10",
          createdAt: 1_010,
          status: "ready",
        },
      ),
    ).toBe(false);
    expect(
      await table.applyProjectionEvent(
        "byCreated",
        ["repo", "dev", "repo-11"],
        LamportVersion.parse(1),
        "put",
        {
          name: "repo-11",
          createdAt: 1_011,
          status: "ready",
        },
      ),
    ).toBe(false);

    // Final index matches exact primary state: 11 repos, repo-10 at createdAt 9999, repo-11 absent
    const finalEntries = await table.queryIndex("byCreated", ["dev"], { limit: 50 });
    expect(finalEntries.entries.length).toBe(11);
    expect(finalEntries.entries.at(-1)?.indexKey).toEqual(["dev", 9_999, "repo-10"]);
    expect(finalEntries.entries.some((e) => e.primaryKey[2] === "repo-11")).toBe(false);
  });

  test("online building -> ready backfill never overwrites live fenced mutations or deletes", async () => {
    const cluster = new LocalKeystoneTableCluster("acct-backfill");
    const rawPrimary = cluster.createClient();

    // Seed 6 pre-existing rows BEFORE the secondary index existed (no outbox entries for these)
    for (let i = 0; i < 6; i++) {
      const name = `legacy-${i}`;
      await rawPrimary.put(["repo", "main", name], {
        name,
        createdAt: 100 + i,
        status: "ready",
      });
    }

    const table = createRepoIndexedTable(cluster, { syncFastPath: false });
    expect(await table.indexStatus("byCreated")).toBe("building");
    let buildingErr: unknown = null;
    try {
      await table.queryIndex("byCreated", ["main"]);
    } catch (err) {
      buildingErr = err;
    }
    expect(String(buildingErr)).toMatch(/still building/);

    // Concurrent live mutations arrive while index is still building
    await table.put(["repo", "main", "legacy-2"], {
      name: "legacy-2",
      createdAt: 555,
      status: "ready",
    });
    await table.rm(["repo", "main", "legacy-4"]);
    await table.drainOutbox();

    // Now run online backfill (scans primary at version 0) -> must NOT overwrite legacy-2 (v1) or resurrect legacy-4 (v2)
    const backfill = await table.backfillIndex("byCreated", { batchSize: 2 });
    expect(backfill.status).toBe("ready");
    expect(await table.indexStatus("byCreated")).toBe("ready");

    const entries = await table.queryIndex("byCreated", ["main"]);
    expect(entries.entries.map((e) => e.indexKey)).toEqual([
      ["main", 100, "legacy-0"],
      ["main", 101, "legacy-1"],
      ["main", 103, "legacy-3"],
      ["main", 105, "legacy-5"],
      ["main", 555, "legacy-2"],
    ]);
  });

  test("fast-check: randomized put/rm/split/drain/stale-replay converges to exact primary projection", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.oneof(
            fc.record({
              op: fc.constant("put" as const),
              id: fc.integer({ min: 0, max: 9 }),
              ts: fc.integer({ min: 1, max: 50 }),
              ready: fc.boolean(),
            }),
            fc.record({
              op: fc.constant("rm" as const),
              id: fc.integer({ min: 0, max: 9 }),
            }),
            fc.record({
              op: fc.constant("split" as const),
              pick: fc.integer({ min: 0, max: 5 }),
            }),
            fc.record({
              op: fc.constant("drain" as const),
            }),
          ),
          { minLength: 8, maxLength: 40 },
        ),
        async (ops) => {
          const cluster = new LocalKeystoneTableCluster("acct-prop");
          const table = createRepoIndexedTable(cluster, { syncFastPath: false });
          await table.markIndexReady("byCreated");
          await table.markIndexReady("byTrigram");

          const oracle = new Map<string, RepoRow>();
          const seenEvents: Array<{ key: TupleKey; version: number; value: RepoRow }> = [];

          for (const step of ops) {
            if (step.op === "put") {
              const name = `r-${step.id}`;
              const row: RepoRow = {
                name,
                createdAt: step.ts,
                status: step.ready ? "ready" : "creating",
              };
              const res = await table.put(["repo", "ns", name], row);
              oracle.set(name, row);
              if (res.version !== undefined) {
                seenEvents.push({ key: ["repo", "ns", name], version: res.version, value: row });
              }
            } else if (step.op === "rm") {
              const name = `r-${step.id}`;
              await table.rm(["repo", "ns", name]);
              oracle.delete(name);
            } else if (step.op === "split") {
              const ids = cluster.listShardIds();
              const pick = ids[step.pick % ids.length];
              if (pick !== undefined) cluster.splitShard(pick);
            } else {
              await table.drainOutbox();
            }
          }

          await table.drainOutbox();

          // Replay a few stale events out of order — index MUST remain identical to oracle
          for (const stale of seenEvents.slice(0, 3)) {
            await table.applyProjectionEvent(
              "byCreated",
              stale.key,
              LamportVersion.parse(stale.version),
              "put",
              stale.value,
            );
          }

          const expected = [...oracle.values()]
            .filter((r) => r.status === "ready")
            .sort((a, b) => a.createdAt - b.createdAt || a.name.localeCompare(b.name))
            .map((r) => ["ns", r.createdAt, r.name]);

          const actual = (await table.queryIndex("byCreated", ["ns"], { limit: 100 })).entries.map(
            (e) => e.indexKey,
          );
          expect(actual).toEqual(expected);
        },
      ),
      { numRuns: 20 },
    );
  });

  test("enforces maxOutboxRows backpressure on put and rm without mutating KV or dropping events", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-cap"), host.sql, host.tx);
    shard.initRoot(TableName.parse("bounded-outbox"));
    shard.enableOutbox();

    const maxOutboxRows = 3;
    for (let i = 0; i < 3; i++) {
      expect(
        shard.put(OrderedTerm.encode(["k", i]), EncodedValue.encode({ i }), undefined, {
          maxOutboxRows,
          retryAfterMs: 250,
        }),
      ).toMatchObject({ ok: true, swapped: true });
    }
    expect(shard.outboxCount()).toBe(3);

    // 4th put must shed cleanly with OUTBOX_BACKPRESSURE and leave keystone_kv + keystone_outbox untouched.
    expect(
      shard.put(OrderedTerm.encode(["k", 99]), EncodedValue.encode({ i: 99 }), undefined, {
        maxOutboxRows,
        retryAfterMs: 250,
      }),
    ).toEqual({
      ok: false,
      code: "OVERLOADED",
      reason: "OUTBOX_BACKPRESSURE",
      retryAfterMs: 250,
    });
    expect(shard.get(OrderedTerm.encode(["k", 99]))).toEqual({ ok: true, found: false });
    expect(shard.outboxCount()).toBe(3);

    // rm must also shed cleanly with OUTBOX_BACKPRESSURE when at cap and preserve the key.
    expect(
      shard.rm(OrderedTerm.encode(["k", 0]), undefined, { maxOutboxRows, retryAfterMs: 250 }),
    ).toEqual({
      ok: false,
      code: "OVERLOADED",
      reason: "OUTBOX_BACKPRESSURE",
      retryAfterMs: 250,
    });
    expect(shard.get(OrderedTerm.encode(["k", 0]))).toMatchObject({ ok: true, found: true });
    expect(shard.outboxCount()).toBe(3);

    // Acking 1 outbox entry immediately unblocks mutations again.
    const batch = shard.readOutbox(1);
    expect(batch).toHaveLength(1);
    expect(shard.ackOutbox([batch[0]!.seq])).toBe(1);
    expect(shard.outboxCount()).toBe(2);

    expect(
      shard.rm(OrderedTerm.encode(["k", 0]), undefined, { maxOutboxRows, retryAfterMs: 250 }),
    ).toMatchObject({ ok: true, deleted: true });
    expect(shard.outboxCount()).toBe(3);
  });

  test("apply-before-ack discipline preserves unacked outbox entries when index writes fail", async () => {
    const cluster = new LocalKeystoneTableCluster("fail-before-ack");
    for (const shard of cluster.shards.values()) {
      shard.enableOutbox();
    }
    const totalOutboxEntries = () => {
      let total = 0;
      for (const shard of cluster.shards.values()) {
        total += shard.outboxCount();
      }
      return total;
    };

    let failIndexWrites = false;
    const indexClusters = new Map<string, LocalKeystoneTableCluster>();
    const openIndexTable = (name: TableName) => {
      let indexCluster = indexClusters.get(name);
      if (indexCluster === undefined) {
        indexCluster = new LocalKeystoneTableCluster(name);
        indexClusters.set(name, indexCluster);
      }
      const inner = indexCluster.createClient();
      return {
        put: async (...args: Parameters<KeystoneClient["put"]>) => {
          if (failIndexWrites) throw new Error("injected index RPC outage");
          return inner.put(...args);
        },
        get: (...args: Parameters<KeystoneClient["get"]>) => inner.get(...args),
        rm: async (...args: Parameters<KeystoneClient["rm"]>) => {
          if (failIndexWrites) throw new Error("injected index RPC outage");
          return inner.rm(...args);
        },
        scan: (...args: Parameters<KeystoneClient["scan"]>) => inner.scan(...args),
      };
    };

    const indexed = new KeystoneIndexedTable({
      name: "fail-before-ack",
      primary: cluster.createClient(),
      openIndexTable,
      indexes: {
        byCreated: {
          name: "byCreated",
          project: (primaryKey, value) => {
            const row = parseRepoRow(value);
            if (primaryKey[0] !== "repo" || row === null || row.status !== "ready") return [];
            const ns = primaryKey[1];
            if (typeof ns !== "string") return [];
            return [{ key: [ns, row.createdAt, row.name], value: { name: row.name } }];
          },
        },
      },
      syncFastPath: false,
      listShards: async () => cluster.listShardIds(),
      shardOutbox: (id) => cluster.outboxStub(id),
    });
    await indexed.backfillIndex("byCreated");

    failIndexWrites = true;
    await indexed.put(["repo", "ns", "r1"], {
      name: "r1",
      namespace: "ns",
      createdAt: 100,
      status: "ready",
    });

    // Drain fails mid-apply: outbox MUST NOT be acked!
    let caughtError: unknown = null;
    try {
      await indexed.drainOutbox();
    } catch (err) {
      caughtError = err;
    }
    expect(caughtError).toBeInstanceOf(Error);
    expect((caughtError as Error).message).toContain("injected index RPC outage");
    expect(totalOutboxEntries()).toBe(1);

    // Once the outage recovers, the next drain applies and acks cleanly.
    failIndexWrites = false;
    const drained = await indexed.drainOutbox();
    expect(drained.eventsProcessed).toBe(1);
    expect(drained.eventsAcked).toBe(1);
    expect(totalOutboxEntries()).toBe(0);

    const queried = await indexed.queryIndex("byCreated", ["ns"], { limit: 10 });
    expect(queried.entries.map((e) => e.indexKey)).toEqual([["ns", 100, "r1"]]);
  });
});
