import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  KeystoneClient,
  KeystoneReadCache,
  MemoryReadCacheStore,
  type KeystoneTableHandle,
  type TxCheck,
  type TxRequest,
  type TxResult,
} from "@keystonedb/client";
import {
  ColocationDepth,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireTxResult,
  fromWireTxCheck,
  fromWireTxOp,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type TupleKey,
} from "@keystonedb/shared";
import { KeystoneShardCore } from "../src/core.js";

function createCountingSqliteHost(existingDb?: Database): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
  readonly queries: string[];
  resetQueries(): void;
} {
  const db = existingDb ?? new Database(":memory:");
  const queries: string[] = [];

  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: unknown[]) {
      queries.push(query.trim());
      const stmt = db.query(query);
      const isRead = /^\s*(SELECT|PRAGMA|EXPLAIN)\b/i.test(query);
      if (isRead) {
        const rows = stmt.all(...(bindings as never[])) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) throw new Error(`Expected one row for: ${query}`);
            return first;
          },
        };
      }
      stmt.run(...(bindings as never[]));
      return {
        toArray: () => [],
        one: () => {
          throw new Error(`No row returned for write query: ${query}`);
        },
      };
    },
  };

  let txDepth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      if (txDepth === 0) {
        db.exec("BEGIN IMMEDIATE");
      } else {
        db.exec(`SAVEPOINT sp_${txDepth}`);
      }
      txDepth += 1;
      try {
        const res = fn();
        txDepth -= 1;
        if (txDepth === 0) {
          db.exec("COMMIT");
        } else {
          db.exec(`RELEASE SAVEPOINT sp_${txDepth}`);
        }
        return res;
      } catch (err) {
        txDepth -= 1;
        if (txDepth === 0) {
          db.exec("ROLLBACK");
        } else {
          db.exec(`ROLLBACK TO SAVEPOINT sp_${txDepth}`);
          db.exec(`RELEASE SAVEPOINT sp_${txDepth}`);
        }
        throw err;
      }
    },
  };

  return {
    db,
    sql,
    tx,
    queries,
    resetQueries() {
      queries.length = 0;
    },
  };
}

function makeClient(shard: KeystoneShardCore, depth: number): KeystoneClient {
  const rootId = ShardId.parse("shard-0");
  return new KeystoneClient({
    rootShardId: rootId,
    colocationDepth: depth,
    getShard: () => ({
      put: async (key, value, expected, issuedAt, recordOutbox, expiresAtMs, expectedVersion) =>
        toWirePutResult(
          shard.put(
            OrderedTerm.parse(key),
            EncodedValue.parse(value),
            expected === undefined
              ? undefined
              : expected === null
                ? null
                : EncodedValue.parse(expected),
            {
              ...(issuedAt !== undefined ? { nowMs: issuedAt } : {}),
              ...(recordOutbox !== undefined ? { recordOutbox } : {}),
              ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
              ...(expectedVersion !== undefined
                ? { expectedVersion: LamportVersion.parse(expectedVersion) }
                : {}),
            },
          ),
        ),
      tx: async (group, checks, ops, issuedAt) =>
        toWireTxResult(
          shard.tx(OrderedTerm.parse(group), checks.map(fromWireTxCheck), ops.map(fromWireTxOp), {
            ...(issuedAt !== undefined ? { nowMs: issuedAt } : {}),
            recordWatchLog: false,
          }),
        ),
      get: async (key, issuedAt) => toWireGetResult(shard.get(OrderedTerm.parse(key), issuedAt)),
      rm: async (key, expected, issuedAt, recordOutbox, expectedVersion) =>
        toWireRmResult(
          shard.rm(
            OrderedTerm.parse(key),
            expected !== undefined ? EncodedValue.parse(expected) : undefined,
            {
              ...(issuedAt !== undefined ? { nowMs: issuedAt } : {}),
              recordWatchLog: false,
              ...(recordOutbox !== undefined ? { recordOutbox } : {}),
              ...(expectedVersion !== undefined
                ? { expectedVersion: LamportVersion.parse(expectedVersion) }
                : {}),
            },
          ),
        ),
      scanPage: async () => {
        throw new Error("unexpected scanPage");
      },
    }),
  });
}

describe("KEYSTONE Round 7 bughunt repros (colocated tx, version ABA, perf, SRS cost)", () => {
  test("R7-BUG 2A: rm() + DO eviction during buffered write window must NOT regress Lamport version (ABA safety)", () => {
    const host1 = createCountingSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const core1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    core1.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));

    const k = OrderedTerm.encode(["h", "h1", "k"]);
    const p1 = core1.put(k, EncodedValue.encode({ a: 1 }), undefined, { recordWatchLog: false });
    expect(p1.ok && p1.swapped).toBe(true);
    if (!p1.ok || !p1.swapped) throw new Error("unreachable");
    expect(p1.version).toBe(LamportVersion.parse(1));

    const r1 = core1.rm(k, undefined, { recordWatchLog: false });
    expect(r1.ok && r1.deleted).toBe(true);
    if (!r1.ok || !r1.deleted) throw new Error("unreachable");
    expect(r1.version).toBe(LamportVersion.parse(2));

    // Simulate DO eviction (cold wake on the exact same SQLite DB without flushMeta).
    const host2 = createCountingSqliteHost(host1.db);
    const core2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    const p2 = core2.put(k, EncodedValue.encode({ a: 2 }), undefined, { recordWatchLog: false });
    expect(p2.ok && p2.swapped).toBe(true);
    if (!p2.ok || !p2.swapped) throw new Error("unreachable");
    // Must strictly exceed both p1.version (1) and r1.version (2) — never reuse version 1!
    expect(p2.version).toBeGreaterThan(2);
  });

  test("R7-BUG 2B: tx() deleting an expired row + DO eviction must NOT regress Lamport version", () => {
    const host1 = createCountingSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const core1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    core1.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));

    const g = OrderedTerm.encode(["h", "h1"]);
    const k = OrderedTerm.encode(["h", "h1", "lease"]);
    const p1 = core1.put(k, EncodedValue.encode({ owner: "a" }), undefined, {
      nowMs: 1_000,
      expiresAtMs: 1_500,
      recordWatchLog: false,
    });
    expect(p1.ok && p1.swapped).toBe(true);
    if (!p1.ok || !p1.swapped) throw new Error("unreachable");
    expect(p1.version).toBe(LamportVersion.parse(1));

    // Clock advances past expiry; tx() rm physically deletes the expired row without emitting an event.
    const tDel = core1.tx(g, [], [{ op: "rm", key: k }], {
      nowMs: 2_000,
      recordWatchLog: false,
    });
    expect(tDel.ok && tDel.committed).toBe(true);

    // Simulate DO eviction right after expired-row cleanup.
    const host2 = createCountingSqliteHost(host1.db);
    const core2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    const p2 = core2.put(k, EncodedValue.encode({ owner: "b" }), undefined, {
      nowMs: 2_001,
      recordWatchLog: false,
    });
    expect(p2.ok && p2.swapped).toBe(true);
    if (!p2.ok || !p2.swapped) throw new Error("unreachable");
    // Must never reuse version 1!
    expect(p2.version).toBeGreaterThan(1);
  });

  test("R7-BUG 2C: tx() ending in rm + DO eviction must NOT regress Lamport version", () => {
    const host1 = createCountingSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const core1 = new KeystoneShardCore(shardId, host1.sql, host1.tx);
    core1.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));

    const g = OrderedTerm.encode(["h", "h1"]);
    const k = OrderedTerm.encode(["h", "h1", "msg", "1"]);
    const t1 = core1.tx(
      g,
      [{ kind: "ifAbsent", key: k }],
      [{ op: "put", key: k, value: EncodedValue.encode("hello") }],
      { recordWatchLog: false },
    );
    expect(t1.ok && t1.committed).toBe(true);
    if (!t1.ok || !t1.committed) throw new Error("unreachable");
    expect(t1.version).toBe(LamportVersion.parse(1));

    const t2 = core1.tx(g, [{ kind: "ifExists", key: k }], [{ op: "rm", key: k }], {
      recordWatchLog: false,
    });
    expect(t2.ok && t2.committed).toBe(true);
    if (!t2.ok || !t2.committed) throw new Error("unreachable");
    expect(t2.version).toBe(LamportVersion.parse(2));

    // Simulate DO eviction right after rm-only tx().
    const host2 = createCountingSqliteHost(host1.db);
    const core2 = new KeystoneShardCore(shardId, host2.sql, host2.tx);
    const t3 = core2.tx(
      g,
      [{ kind: "ifAbsent", key: k }],
      [{ op: "put", key: k, value: EncodedValue.encode("hello2") }],
      { recordWatchLog: false },
    );
    expect(t3.ok && t3.committed).toBe(true);
    if (!t3.ok || !t3.committed) throw new Error("unreachable");
    expect(t3.version).toBeGreaterThan(2);
  });

  test("R7-BUG 4: tx() Phase 2 maxOutboxRows counts ALL ops when a later op enables recordOutbox", () => {
    const host = createCountingSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    core.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));

    const g = OrderedTerm.encode(["h", "h1"]);
    const k1 = OrderedTerm.encode(["h", "h1", "a"]);
    const k2 = OrderedTerm.encode(["h", "h1", "b"]);

    // op[0] omits recordOutbox; op[1] sets recordOutbox: true -> Phase 3 writes 2 outbox rows!
    // With maxOutboxRows: 1, Phase 2 MUST reject with OUTBOX_BACKPRESSURE and commit 0 writes.
    const res = core.tx(
      g,
      [],
      [
        { op: "put", key: k1, value: EncodedValue.encode(1) },
        { op: "put", key: k2, value: EncodedValue.encode(2), recordOutbox: true },
      ],
      { maxOutboxRows: 1, recordWatchLog: false },
    );
    expect(res).toMatchObject({
      ok: false,
      code: "OVERLOADED",
      reason: "OUTBOX_BACKPRESSURE",
    });
    expect(core.rowCount()).toBe(0);
    expect(core.outboxCount()).toBe(0);
  });

  test("R7-BUG 5: tx() reads each distinct key at most ONCE from keystone_kv across checks + precheck + apply", () => {
    const host = createCountingSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    core.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));

    const g = OrderedTerm.encode(["h", "h1"]);
    const kAgent = OrderedTerm.encode(["h", "h1", "agent", "a1"]);
    const kIdem = OrderedTerm.encode(["h", "h1", "idem", "req-1"]);
    const kQlen = OrderedTerm.encode(["h", "h1", "qlen", "a1"]);
    const kMsg = OrderedTerm.encode(["h", "h1", "msg", "a1", "001"]);

    core.put(kAgent, EncodedValue.encode({ status: "idle" }), undefined, { recordWatchLog: false });
    core.put(kQlen, EncodedValue.encode(0), undefined, { recordWatchLog: false });

    // Warm hot tx #2 so kv_bytes_dirty is already persisted.
    host.resetQueries();
    const res = core.tx(
      g,
      [
        { kind: "ifExists", key: kAgent },
        { kind: "ifAbsent", key: kIdem },
        { kind: "expected", key: kQlen, expected: EncodedValue.encode(0) },
      ],
      [
        { op: "put", key: kIdem, value: EncodedValue.encode("sub-1") },
        { op: "put", key: kQlen, value: EncodedValue.encode(1) },
        { op: "put", key: kMsg, value: EncodedValue.encode({ text: "hi" }) },
      ],
      { recordWatchLog: false },
    );
    expect(res.ok && res.committed).toBe(true);

    const kvSelects = host.queries.filter((q) => /^SELECT\b[\s\S]*\bFROM keystone_kv\b/i.test(q));
    // 4 distinct keys (kAgent, kIdem, kQlen, kMsg) => at most 4 SELECTs total (was 10!).
    expect(kvSelects.length).toBeLessThanOrEqual(4);

    // Hot tx ending in put should touch 0 keystone_meta & 0 keystone_watch_log writes!
    const metaWrites = host.queries.filter((q) =>
      /^(INSERT|UPDATE|DELETE)\b[\s\S]*\bkeystone_meta\b/i.test(q),
    );
    const watchWrites = host.queries.filter((q) =>
      /^(INSERT|UPDATE|DELETE)\b[\s\S]*\bkeystone_watch_log\b/i.test(q),
    );
    expect(metaWrites).toEqual([]);
    expect(watchWrites).toEqual([]);
  });

  test("R7-BUG 6: KeystoneClient validates ambiguous TxCheck predicates & supports request.recordOutbox", async () => {
    const host = createCountingSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    core.initRoot(TableName.parse("t"), null, ColocationDepth.parse(2));
    const client = makeClient(core, 2);

    const ambiguousCheck = {
      key: ["h", "h1", "k"] as TupleKey,
      ifAbsent: true,
      expectedVersion: 1,
    } as unknown as TxCheck;

    let threw = false;
    try {
      await client.tx({
        checks: [ambiguousCheck],
        ops: [{ op: "put", key: ["h", "h1", "k"], value: 1 }],
      });
    } catch (err) {
      threw = err instanceof RangeError;
    }
    expect(threw).toBe(true);

    // Top-level recordOutbox on TxRequest enables outbox for ops in the transaction.
    const committed = await client.tx({
      ops: [{ op: "put", key: ["h", "h1", "k2"], value: "ok" }],
      recordOutbox: true,
    });
    expect(committed.committed).toBe(true);
    expect(core.outboxCount()).toBe(1);

    // rm() rejects ambiguous ifExists + expectedVersion.
    let rmThrew = false;
    try {
      await client.rm(["h", "h1", "k2"], { ifExists: true, expectedVersion: 1 });
    } catch (err) {
      rmThrew = err instanceof RangeError;
    }
    expect(rmThrew).toBe(true);
  });

  test("R7-BUG 9: KeystoneReadCache.tx() evicts mutated keys even when underlying tx() throws", async () => {
    let failTx = false;
    let stored = { v: 1 };
    let ver = LamportVersion.parse(1);
    const table: KeystoneTableHandle<[], unknown> = {
      async put() {
        return { swapped: true, value: stored, previous: undefined };
      },
      async get() {
        return { found: true, value: stored, version: ver };
      },
      async rm() {
        return { deleted: true, previous: stored };
      },
      async tx(_req: TxRequest): Promise<TxResult> {
        stored = { v: 2 };
        ver = LamportVersion.parse(2);
        if (failTx) {
          throw new Error("ambiguous network drop after server commit");
        }
        return { committed: true, version: ver, versions: [ver] };
      },
      async scan() {
        return [];
      },
    };

    const cache = new KeystoneReadCache(table, {
      l1: new MemoryReadCacheStore({ maxEntries: 16 }),
      ttlMs: 60_000,
    });

    const key: TupleKey = ["h", "h1", "doc"];
    // Populate L1 cache with v=1.
    expect(await cache.get(key)).toEqual({
      found: true,
      value: { v: 1 },
      version: LamportVersion.parse(1),
    });

    // Trigger a tx() that commits on server then throws an ambiguous transport error.
    failTx = true;
    let caught = false;
    try {
      await cache.tx({ ops: [{ op: "put", key, value: { v: 2 } }] });
    } catch {
      caught = true;
    }
    expect(caught).toBe(true);

    // Next read MUST NOT serve stale cached v=1!
    expect(await cache.get(key)).toEqual({
      found: true,
      value: { v: 2 },
      version: LamportVersion.parse(2),
    });
  });
});
