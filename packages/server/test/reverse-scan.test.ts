import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  KeystoneClient,
  IsolateRouteCache,
  type KeystoneShardClientStub,
  type ScanItem,
  type ScanResult,
} from "@keystonedb/client";
import {
  ShardId,
  compareTuples,
  Cursor,
  KeystoneKeyOutOfRangeError,
  KeystoneMaxHopsExceededError,
  KeystoneOverloadedError,
  EncodedValue,
  OrderedTerm,
  ScanCursor,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type JsonValue,
  type SqlValue,
  type TupleKey,
} from "@keystonedb/shared";
import * as fc from "fast-check";
import { KeystoneRouterCore } from "../src/router-core.ts";
import { KeystoneShardCore } from "../src/shard-core.ts";

function createBunSqliteHost(): { sql: KeystoneSqlStorage; tx: KeystoneTransactionHost } {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((value) =>
        value instanceof ArrayBuffer ? new Uint8Array(value) : value,
      );
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) throw new Error(`Expected 1 row from ${query}`);
          return first;
        },
      };
    },
  };
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      db.run("BEGIN IMMEDIATE");
      try {
        const result = fn();
        db.run("COMMIT");
        return result;
      } catch (err) {
        db.run("ROLLBACK");
        throw err;
      }
    },
  };
  return { sql, tx };
}

interface SimCluster {
  readonly shards: Map<string, KeystoneShardCore>;
  readonly router: KeystoneRouterCore;
  splitShard(shardId: string, explicitMid?: OrderedTerm, notifyRouter?: boolean): string | null;
  makeClient(options?: {
    withRouter?: boolean;
    maxHops?: number;
    maxRetries?: number;
    cache?: IsolateRouteCache;
  }): KeystoneClient;
}

function createSimCluster(): SimCluster {
  const shards = new Map<string, KeystoneShardCore>();
  let nextShardNum = 1;

  const createShard = (id: string, isRoot = false): KeystoneShardCore => {
    const host = createBunSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse(id), host.sql, host.tx);
    if (isRoot) core.initRoot();
    shards.set(id, core);
    return core;
  };

  createShard("s0", true);
  const routerHost = createBunSqliteHost();
  const router = new KeystoneRouterCore(ShardId.parse("s0"), routerHost.sql, routerHost.tx);

  const splitShard = (
    shardId: string,
    explicitMid?: OrderedTerm,
    notifyRouter = true,
  ): string | null => {
    const core = shards.get(shardId);
    if (core === undefined) return null;
    const rightId = `s${nextShardNum}`;
    nextShardNum += 1;
    const payload = core.beginSplit(ShardId.parse(rightId), explicitMid);
    if (payload === null) return null;
    const right = createShard(rightId);
    const copied = right.applySplitCopy(payload);
    if (!copied.matches) {
      core.abortSplit(ShardId.parse(rightId));
      return null;
    }
    const notice = core.commitSplit(ShardId.parse(rightId));
    if (notice === null) return null;
    if (notifyRouter) {
      router.applyNotice(notice);
    }
    return rightId;
  };

  const makeClient = (options?: {
    withRouter?: boolean;
    maxHops?: number;
    maxRetries?: number;
    cache?: IsolateRouteCache;
  }): KeystoneClient =>
    new KeystoneClient({
      rootShardId: ShardId.parse("s0"),
      ...(options?.cache !== undefined ? { cache: options.cache } : {}),
      ...(options?.maxHops !== undefined ? { maxHops: options.maxHops } : {}),
      ...(options?.maxRetries !== undefined ? { maxRetries: options.maxRetries } : {}),
      onRetryDelay: async () => {},
      ...(options?.withRouter === false
        ? {}
        : {
            router: {
              snapshot: async () => router.snapshot().map(toWireRouteEntry),
            },
          }),
      getShard: (shardId): KeystoneShardClientStub => {
        const core = shards.get(shardId);
        if (core === undefined) throw new Error(`unknown shard ${shardId}`);
        return {
          put: async (key, value, expected) =>
            toWirePutResult(
              core.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
              ),
            ),
          get: async (key) => toWireGetResult(core.get(OrderedTerm.parse(key))),
          rm: async (key, expected) =>
            toWireRmResult(
              core.rm(
                OrderedTerm.parse(key),
                expected !== undefined ? EncodedValue.parse(expected) : undefined,
              ),
            ),
          scanPage: async (cursor, endBound, limit, _issuedAt, traceScanId, direction) =>
            toWireScanPageResult(
              core.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
                direction ?? "asc",
                traceScanId,
              ),
            ),
        };
      },
    });

  return { shards, router, splitShard, makeClient };
}

async function scanAll(
  client: KeystoneClient,
  prefix: TupleKey,
  direction: "asc" | "desc",
  limit: number,
): Promise<ScanItem[]> {
  const out: ScanItem[] = [];
  let cursor: ScanCursor | null = null;
  let guard = 0;
  while (guard < 500) {
    guard += 1;
    const page: ScanResult =
      cursor !== null
        ? await client.scan(cursor, { limit })
        : await client.scan(prefix, { direction, limit });
    out.push(...page.entries);
    if (page.cursor === null) break;
    expect(page.cursor.direction).toBe(direction);
    cursor = page.cursor;
  }
  expect(guard).toBeLessThan(500);
  return out;
}

describe("Step 5: Split-safe reverse scan (direction: desc via Lehman-Yao right-chase)", () => {
  test("matches exact reverse of asc across empty table, empty tuple [], NUL bytes, and prefixes", async () => {
    const cluster = createSimCluster();
    const client = cluster.makeClient();

    // Empty table returns empty + null cursor
    expect(await client.scan([], { direction: "desc", limit: 5 })).toEqual({
      entries: [],
      cursor: null,
    });

    const keys: TupleKey[] = [
      [],
      ["a", "\0"],
      ["a", "\0", 1],
      ["a", "b"],
      ["a", "c"],
      ["b", 0],
      ["b", 1],
      ["b", 2],
      ["c", "end"],
    ];
    for (let i = 0; i < keys.length; i++) {
      await client.put(keys[i]!, { idx: i });
    }

    for (const limit of [1, 2, 3, 5, 20]) {
      const asc = await scanAll(client, [], "asc", limit);
      const desc = await scanAll(client, [], "desc", limit);
      expect(desc.map((e) => e.key.decode())).toEqual(asc.map((e) => e.key.decode()).reverse());
      expect(desc.map((e) => e.value)).toEqual(asc.map((e) => e.value).reverse());

      const ascPrefix = await scanAll(client, ["a"], "asc", limit);
      const descPrefix = await scanAll(client, ["a"], "desc", limit);
      expect(descPrefix.map((e) => e.key.decode())).toEqual(
        ascPrefix.map((e) => e.key.decode()).reverse(),
      );
    }

    // Single key equal to start bound returns cursor: null immediately when limit == 1
    const singlePage = await client.scan(["c", "end"], { direction: "desc", limit: 1 });
    expect(singlePage.entries.map((e) => e.key.decode())).toEqual([["c", "end"]]);
    expect(singlePage.cursor).toBeNull();
  });

  test("stale cached predecessor splitting concurrently triggers Lehman-Yao right-chase without missing keys", async () => {
    const cluster = createSimCluster();
    const writer = cluster.makeClient();

    for (let i = 0; i < 12; i++) {
      await writer.put(["k", i], i);
    }

    // Initial split: s0 [EMPTY, ["k", 8]), s1 [["k", 8], null)
    const s1 = cluster.splitShard("s0", OrderedTerm.encode(["k", 8]), true);
    expect(s1).toBe("s1");

    // Scanner client warms cache with ONLY s0 and s1 (no router attached so cache stays stale!)
    const staleCache = new IsolateRouteCache(ShardId.parse("s0"));
    staleCache.learn(OrderedTerm.encode(["k", 8]), ShardId.parse("s1"));
    const scanner = cluster.makeClient({ withRouter: false, cache: staleCache });

    // Page 1 reads top 3 keys from s1: 11, 10, 9 -> cursor end = ["k", 9]
    const page1 = await scanner.scan(["k"], { direction: "desc", limit: 3 });
    expect(page1.entries.map((e) => e.key.decode())).toEqual([
      ["k", 11],
      ["k", 10],
      ["k", 9],
    ]);
    expect(page1.cursor).not.toBeNull();
    expect(page1.cursor!.direction).toBe("desc");

    // CONCURRENTLY split s0 into s0 [EMPTY, ["k", 4]) and s2 [["k", 4], ["k", 8])
    // AND split s2 into s2 [["k", 4], ["k", 6]) and s3 [["k", 6], ["k", 8])!
    // Scanner's cache STILL thinks s0 is the immediate predecessor of s1!
    const s2 = cluster.splitShard("s0", OrderedTerm.encode(["k", 4]), false);
    expect(s2).toBe("s2");
    const s3 = cluster.splitShard("s2", OrderedTerm.encode(["k", 6]), false);
    expect(s3).toBe("s3");

    // Continue pagination using ONLY the opaque ScanCursor (no prefix, no direction passed):
    // s1 emits 8 (hits s1.lo = ["k", 8]), steps left to stale s0 -> MOVED to s2 -> MOVED to s3
    // -> emits 7, 6 -> steps left to s2 -> emits 5, 4 -> steps left to s0 -> emits 3, 2, 1, 0!
    const rest: TupleKey[] = [];
    let cur = page1.cursor;
    while (cur !== null) {
      const page = await scanner.scan(cur, { limit: 3 });
      for (const entry of page.entries) {
        rest.push(entry.key.decode());
      }
      cur = page.cursor;
    }

    expect(rest).toEqual([
      ["k", 8],
      ["k", 7],
      ["k", 6],
      ["k", 5],
      ["k", 4],
      ["k", 3],
      ["k", 2],
      ["k", 1],
      ["k", 0],
    ]);
  });

  test("handles endBound == shard.hi, exact shard.lo page boundary, direction mismatch, and misrouted shard rejection", async () => {
    const cluster = createSimCluster();
    const client = cluster.makeClient({ withRouter: false });

    for (let i = 0; i < 6; i++) {
      await client.put(["n", i], i);
    }
    // s0: [EMPTY, ["n", 3]), s1: [["n", 3], null)
    expect(cluster.splitShard("s0", OrderedTerm.encode(["n", 3]), false)).toBe("s1");

    const s0 = cluster.shards.get("s0")!;
    const s1 = cluster.shards.get("s1")!;

    // Calling s0 with endBound == s0.hi (["n", 3]) is NOT MOVED — s0 owns < ["n", 3]!
    const exactHiPage = s0.scanPage(
      Cursor.START,
      Cursor.at(OrderedTerm.encode(["n", 3])),
      10,
      "desc",
    );
    expect(exactHiPage.ok).toBe(true);
    if (exactHiPage.ok) {
      expect(exactHiPage.entries.map((e) => e.key.decode())).toEqual([
        ["n", 2],
        ["n", 1],
        ["n", 0],
      ]);
      expect(exactHiPage.nextCursor).toBeNull();
    }

    // Calling s1 with endBound == s1.lo (["n", 3]) must throw KeystoneKeyOutOfRangeError!
    expect(() =>
      s1.scanPage(Cursor.START, Cursor.at(OrderedTerm.encode(["n", 3])), 10, "desc"),
    ).toThrow(KeystoneKeyOutOfRangeError);

    // Page boundary lands EXACTLY on s1.lo (["n", 3]) with limit=3 -> next page crosses to s0 cleanly!
    const p1 = await client.scan(["n"], { direction: "desc", limit: 3 });
    expect(p1.entries.map((e) => e.key.decode())).toEqual([
      ["n", 5],
      ["n", 4],
      ["n", 3],
    ]);
    expect(p1.cursor).not.toBeNull();

    // Contradicting cursor's direction throws RangeError
    let dirErr: unknown;
    try {
      await client.scan(p1.cursor!, { direction: "asc", limit: 3 });
    } catch (e) {
      dirErr = e;
    }
    expect(dirErr).toBeInstanceOf(RangeError);

    // Continuation with matching or omitted direction reads s0's 3 entries (`limit` filled exactly);
    // the trailing cursor finishes cleanly with `{ entries: [], cursor: null }`.
    const p2 = await client.scan(p1.cursor!, { limit: 3 });
    expect(p2.entries.map((e) => e.key.decode())).toEqual([
      ["n", 2],
      ["n", 1],
      ["n", 0],
    ]);
    if (p2.cursor !== null) {
      const p3 = await client.scan(p2.cursor, { limit: 3 });
      expect(p3).toEqual({ entries: [], cursor: null });
    }
  });

  test("desc scan throws KeystoneMaxHopsExceededError on MOVED redirect loop and retries OVERLOADED cleanly", async () => {
    const loopClient = new KeystoneClient({
      rootShardId: ShardId.parse("s0"),
      maxHops: 4,
      onRetryDelay: async () => {},
      getShard: () => ({
        put: async () => ({ ok: true as const, swapped: true, value: null, previous: null }),
        get: async () => ({ ok: true as const, found: false as const }),
        rm: async () => ({ ok: true as const, deleted: false, previous: null }),
        scanPage: async () => ({
          ok: false as const,
          code: "MOVED" as const,
          splitKey: OrderedTerm.encode(["m"]).toBytes(),
          rightShardId: "s0",
        }),
      }),
    });

    let loopErr: unknown;
    try {
      await loopClient.scan([], { direction: "desc", limit: 5 });
    } catch (e) {
      loopErr = e;
    }
    expect(loopErr).toBeInstanceOf(KeystoneMaxHopsExceededError);

    let attempts = 0;
    const overloadedClient = new KeystoneClient({
      rootShardId: ShardId.parse("s0"),
      maxRetries: 2,
      onRetryDelay: async () => {},
      getShard: () => ({
        put: async () => ({ ok: true as const, swapped: true, value: null, previous: null }),
        get: async () => ({ ok: true as const, found: false as const }),
        rm: async () => ({ ok: true as const, deleted: false, previous: null }),
        scanPage: async () => {
          attempts += 1;
          return {
            ok: false as const,
            code: "OVERLOADED" as const,
            reason: "QUEUE_LATENESS" as const,
            retryAfterMs: 400,
          };
        },
      }),
    });

    let overloadErr: unknown;
    try {
      await overloadedClient.scan([], { direction: "desc", limit: 5 });
    } catch (e) {
      overloadErr = e;
    }
    expect(attempts).toBe(3);
    expect(overloadErr).toBeInstanceOf(KeystoneOverloadedError);
  });

  test("stale isolate refreshes from router after 2 MOVED hops during desc scan across 260 shards", async () => {
    const totalShards = 260;
    let shardCalls = 0;
    let snapshotCalls = 0;
    const routerRoutes = Array.from({ length: totalShards }, (_, i) => ({
      splitKey: i === 0 ? OrderedTerm.EMPTY.toBytes() : OrderedTerm.encode(["k", i]).toBytes(),
      shardId: `shard-${i}`,
    }));

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      maxHops: 64,
      routerRefreshAfterMoves: 2,
      router: {
        snapshot: async () => {
          snapshotCalls += 1;
          return routerRoutes;
        },
      },
      getShard: (shardId) => {
        const idx = Number(shardId.replace("shard-", ""));
        return {
          put: async () => ({ ok: false as const, code: "RETRY" as const }),
          get: async () => ({ ok: true as const, found: false as const }),
          rm: async () => ({ ok: false as const, code: "RETRY" as const }),
          scanPage: async () => {
            shardCalls += 1;
            if (idx < totalShards - 1) {
              return {
                ok: false as const,
                code: "MOVED" as const,
                splitKey: OrderedTerm.encode(["k", idx + 1]).toBytes(),
                rightShardId: `shard-${idx + 1}`,
              };
            }
            return {
              ok: true as const,
              entries: [
                {
                  key: OrderedTerm.encode(["k", idx]).toBytes(),
                  value: EncodedValue.encode(idx).toBytes(),
                },
              ],
              nextCursor: null,
              nextShardId: null,
              shardLo: OrderedTerm.encode(["k", idx]).toBytes(),
              shardHi: null,
            };
          },
        };
      },
    });

    // Evict warm state so client starts cold at shard-0, then hits 2 MOVEDs -> refreshes from router -> jumps to shard-259!
    client.cache.markWarmed();
    const res = await client.scan([], { direction: "desc", limit: 1 });
    expect(res.entries.map((e) => e.key.decode())).toEqual([["k", 259]]);
    expect(snapshotCalls).toBe(1);
    expect(shardCalls).toBe(3);
  });

  test("fast-check: paginated desc scans under concurrent writes, deletes, live splits, and cache evictions match exact descending oracle", async () => {
    type Op =
      | { kind: "put"; key: number; val: number }
      | { kind: "rm"; key: number }
      | { kind: "split"; shardIdx: number }
      | { kind: "evict" }
      | { kind: "step_desc"; scannerIdx: number; limit: number };

    const arbOp: fc.Arbitrary<Op> = fc.oneof(
      {
        weight: 4,
        arbitrary: fc.record({
          kind: fc.constant("put" as const),
          key: fc.integer({ min: 0, max: 24 }),
          val: fc.integer({ min: 0, max: 10 }),
        }),
      },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("rm" as const),
          key: fc.integer({ min: 0, max: 24 }),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({
          kind: fc.constant("split" as const),
          shardIdx: fc.integer({ min: 0, max: 15 }),
        }),
      },
      { weight: 1, arbitrary: fc.record({ kind: fc.constant("evict" as const) }) },
      {
        weight: 4,
        arbitrary: fc.record({
          kind: fc.constant("step_desc" as const),
          scannerIdx: fc.integer({ min: 0, max: 1 }),
          limit: fc.integer({ min: 1, max: 4 }),
        }),
      },
    );

    await fc.assert(
      fc.asyncProperty(fc.array(arbOp, { minLength: 10, maxLength: 55 }), async (ops) => {
        const cluster = createSimCluster();
        const writer = cluster.makeClient({ withRouter: true });
        const scannerClients = [
          cluster.makeClient({ withRouter: false }),
          cluster.makeClient({ withRouter: true }),
        ];

        const oracle = new Map<number, number>();
        const everWritten = new Set<number>();

        interface ActiveDescScanner {
          cursor: ScanCursor | null;
          started: boolean;
          done: boolean;
          seen: number[];
          seenSet: Set<number>;
          pre: Set<number>;
        }
        const scanners: ActiveDescScanner[] = [0, 1].map(() => ({
          cursor: null,
          started: false,
          done: false,
          seen: [],
          seenSet: new Set(),
          pre: new Set(),
        }));

        for (const op of ops) {
          if (op.kind === "put") {
            const key: TupleKey = op.key === 0 ? [] : ["item", op.key];
            await writer.put(key, op.val);
            oracle.set(op.key, op.val);
            everWritten.add(op.key);
          } else if (op.kind === "rm") {
            const key: TupleKey = op.key === 0 ? [] : ["item", op.key];
            await writer.rm(key);
            oracle.delete(op.key);
            for (const s of scanners) {
              if (s.started && !s.done) {
                s.pre.delete(op.key);
              }
            }
          } else if (op.kind === "split") {
            const ids = [...cluster.shards.keys()];
            const targetId = ids[op.shardIdx % ids.length];
            if (targetId !== undefined) {
              cluster.splitShard(targetId, undefined, op.shardIdx % 2 === 0);
            }
          } else if (op.kind === "evict") {
            for (const client of scannerClients) {
              client.cache.evict();
            }
          } else if (op.kind === "step_desc") {
            const scanner = scanners[op.scannerIdx]!;
            const client = scannerClients[op.scannerIdx]!;
            if (scanner.done) {
              // Start a fresh consecutive scan
              scanner.started = false;
              scanner.done = false;
              scanner.cursor = null;
              scanner.seen = [];
              scanner.seenSet = new Set();
              scanner.pre = new Set();
            }
            if (!scanner.started) {
              scanner.started = true;
              scanner.pre = new Set(oracle.keys());
            }

            const page =
              scanner.cursor !== null
                ? await client.scan(scanner.cursor, { limit: op.limit })
                : await client.scan([], { direction: "desc", limit: op.limit });

            for (const entry of page.entries) {
              const tuple = entry.key.decode();
              const kNum = tuple.length === 0 ? 0 : Number(tuple[1]);
              // No phantoms, no duplicates, strictly descending
              expect(everWritten.has(kNum)).toBe(true);
              expect(scanner.seenSet.has(kNum)).toBe(false);
              const prev = scanner.seen.at(-1);
              if (prev !== undefined) {
                expect(kNum).toBeLessThan(prev);
              }
              scanner.seen.push(kNum);
              scanner.seenSet.add(kNum);
            }

            if (page.cursor === null) {
              scanner.done = true;
              // Every pre-existing non-deleted key must have been observed!
              for (const k of scanner.pre) {
                expect(scanner.seenSet.has(k)).toBe(true);
              }
            } else {
              expect(page.cursor.direction).toBe("desc");
              scanner.cursor = page.cursor;
            }
          }
        }

        // Quiescent exact oracle check: paginated desc === exact reverse of asc === sorted oracle desc!
        const checkClient = cluster.makeClient({ withRouter: false });
        const asc = await scanAll(checkClient, [], "asc", 2);
        checkClient.cache.evict();
        const desc = await scanAll(checkClient, [], "desc", 2);

        const expectedKeysAsc: TupleKey[] = [...oracle.keys()]
          .sort((a, b) => a - b)
          .map((k) => (k === 0 ? [] : ["item", k]));
        expect(asc.map((e) => e.key.decode())).toEqual(expectedKeysAsc);
        expect(desc.map((e) => e.key.decode())).toEqual([...expectedKeysAsc].reverse());

        // Double check strict descending comparator
        for (let i = 1; i < desc.length; i++) {
          expect(compareTuples(desc[i - 1]!.key.decode(), desc[i]!.key.decode())).toBe(1);
        }
        // Double check values match oracle exactly
        for (const item of desc) {
          const tuple = item.key.decode();
          const kNum = tuple.length === 0 ? 0 : Number(tuple[1]);
          expect(item.value).toBe(oracle.get(kNum) as JsonValue);
        }
      }),
      { numRuns: 80 },
    );
  });
});
