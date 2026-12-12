import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  IsolateRouteCache,
  KeystoneIndexedTable,
  KeystoneWatchStream,
  resolvePrefixBounds,
  type ShardWatchQuery,
} from "@keystonedb/client";
import {
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ScanCursor,
  ShardId,
  TableName,
  toWireOutboxEntry,
  type JsonValue,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
  type TupleKey,
  type WatchEvent,
  type WatchServerFrame,
} from "@keystonedb/shared";
import { KeystoneShardCore, ShardWatchHub, type WatchHubContext } from "../src/core.ts";

function createSqliteHost(): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const normalized = bindings.map((v) => (v instanceof ArrayBuffer ? new Uint8Array(v) : v));
      const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
      return {
        toArray: () => rows,
        one: () => {
          const first = rows[0];
          if (first === undefined) {
            throw new Error(`Expected 1 row from SQLite query: ${query}`);
          }
          return first;
        },
      };
    },
  };
  let txDepth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(fn: () => T): T {
      if (txDepth > 0) return fn();
      txDepth += 1;
      try {
        return db.transaction(fn)();
      } finally {
        txDepth -= 1;
      }
    },
  };
  return { db, sql, tx };
}

class InMemoryWatchSocket {
  private readonly listeners = new Map<string, Set<(ev: { data?: unknown }) => void>>();
  public closed = false;
  private onAccept: (() => void) | null = null;

  constructor(onAccept?: () => void) {
    this.onAccept = onAccept ?? null;
  }

  accept(): void {
    const fn = this.onAccept;
    this.onAccept = null;
    fn?.();
  }

  addEventListener(type: string, fn: (ev: { data?: unknown }) => void): void {
    let set = this.listeners.get(type);
    if (set === undefined) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(fn);
  }

  emitFrame(frame: WatchServerFrame): void {
    if (this.closed) return;
    const data = JSON.stringify(frame);
    for (const fn of this.listeners.get("message") ?? []) {
      fn({ data });
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const fn of this.listeners.get("close") ?? []) {
      fn({});
    }
  }
}

describe("Per-Key TTL & Lease Semantics", () => {
  test("lazy expiry treats expired rows as logically absent across get, scan, count, rm, and CAS before reap", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("leases"));

    const lockKey = OrderedTerm.encode(["lease", "job-1"]);
    const permKey = OrderedTerm.encode(["lease", "perm"]);

    const putLock = shard.put(lockKey, EncodedValue.encode({ owner: "w1" }), null, {
      nowMs: 1_000,
      expiresAtMs: 2_000,
    });
    expect(putLock).toMatchObject({ ok: true, swapped: true, expiresAtMs: 2_000 });
    shard.put(permKey, EncodedValue.encode({ owner: "forever" }), undefined, { nowMs: 1_000 });

    // Before deadline (t = 1_500): live everywhere
    expect(shard.get(lockKey, 1_500)).toMatchObject({
      ok: true,
      found: true,
      expiresAtMs: 2_000,
    });
    expect(shard.countRange(OrderedTerm.EMPTY.toCursor(), null, undefined, 1_500)).toMatchObject({
      ok: true,
      count: 2,
    });
    expect(shard.nextTtlDeadlineMs()).toBe(2_000);

    // At deadline (t = 2_000), BEFORE reapExpired runs:
    // - get returns found: false
    expect(shard.get(lockKey, 2_000)).toEqual({ ok: true, found: false });
    // - asc & desc scans exclude expired row
    const asc = shard.scanPage(OrderedTerm.EMPTY.toCursor(), null, 10, "asc", undefined, 2_000);
    expect(asc.ok && asc.entries.map((e) => e.key.decode())).toEqual([["lease", "perm"]]);
    const desc = shard.scanPage(OrderedTerm.EMPTY.toCursor(), null, 10, "desc", undefined, 2_000);
    expect(desc.ok && desc.entries.map((e) => e.key.decode())).toEqual([["lease", "perm"]]);
    // - countRange excludes expired row
    expect(shard.countRange(OrderedTerm.EMPTY.toCursor(), null, undefined, 2_000)).toMatchObject({
      ok: true,
      count: 1,
    });
    // - expected CAS put MUST fail (cannot renew an expired lease!)
    const badRenew = shard.put(
      lockKey,
      EncodedValue.encode({ owner: "w1", renewed: true }),
      EncodedValue.encode({ owner: "w1" }),
      { nowMs: 2_000, expiresAtMs: 5_000 },
    );
    expect(badRenew).toEqual({ ok: true, swapped: false, value: null, previous: null });
    // - expected CAS rm MUST fail
    const badRm = shard.rm(lockKey, EncodedValue.encode({ owner: "w1" }), { nowMs: 2_000 });
    expect(badRm).toEqual({ ok: true, deleted: false, previous: null });

    // - ifAbsent CAS put MUST succeed over the expired row AND keep exact kvBytes!
    const bytesBeforeOverwrite = shard.kvBytes();
    const acquire = shard.put(lockKey, EncodedValue.encode({ owner: "w2" }), null, {
      nowMs: 2_000,
      expiresAtMs: 4_000,
    });
    expect(acquire).toMatchObject({ ok: true, swapped: true, previous: null, expiresAtMs: 4_000 });
    expect(shard.kvBytes()).toBe(bytesBeforeOverwrite); // same-size value replaced cleanly
    expect(shard.get(lockKey, 2_500)).toMatchObject({
      ok: true,
      found: true,
      expiresAtMs: 4_000,
    });
  });

  test("reapExpired respects split freeze, tracks exact kvBytes, emits outbox expire + watch log, and propagates across splits", () => {
    const leftHost = createSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("shard-L"), leftHost.sql, leftHost.tx);
    left.initRoot(TableName.parse("sessions"));
    left.enableOutbox();

    const kA = OrderedTerm.encode(["s", "a"]);
    const kB = OrderedTerm.encode(["s", "b"]);
    const kC = OrderedTerm.encode(["s", "c"]);
    left.put(kA, EncodedValue.encode({ id: "a" }), undefined, { nowMs: 100, expiresAtMs: 500 });
    left.put(kB, EncodedValue.encode({ id: "b" }), undefined, { nowMs: 100, expiresAtMs: 600 });
    left.put(kC, EncodedValue.encode({ id: "c" }), undefined, { nowMs: 100, expiresAtMs: 500 });

    // Begin split at kB: [kB, +inf) is write-frozen while splitting!
    const rightId = ShardId.parse("shard-R");
    const payload = left.beginSplit(rightId, kB);
    expect(payload).not.toBeNull();
    expect(payload?.entries.map((e) => [e.key.decode(), e.expiresAtMs])).toEqual([
      [["s", "b"], 600],
      [["s", "c"], 500],
    ]);

    // Reap while splitting at t = 500: ONLY kA (< mid) may be reaped; kC (>= mid) stays frozen!
    const midReap = left.reapExpired(500, 10);
    expect(midReap.reaped.map((e) => e.key.decode())).toEqual([["s", "a"]]);
    expect(midReap.reaped[0]?.op).toBe("expire");

    // Apply split copy on R and commit split on L
    const rightHost = createSqliteHost();
    const right = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    expect(right.applySplitCopy(payload!, "sessions")).toMatchObject({
      applied: true,
      matches: true,
    });
    expect(right.nextTtlDeadlineMs()).toBe(500);
    expect(right.watchCompactedThrough()).toBe(payload!.versionClock!);

    const notice = left.commitSplit(rightId);
    expect(notice).not.toBeNull();
    expect(left.nextTtlDeadlineMs()).toBeNull();
    expect(left.kvBytes()).toBe(0);

    // Reap on R at t = 500: kC expires and emits outbox 'expire', next deadline becomes 600 (kB)
    const rReap1 = right.reapExpired(500, 10);
    expect(rReap1.reaped.map((e) => [e.key.decode(), e.op])).toEqual([[["s", "c"], "expire"]]);
    expect(rReap1.nextDeadlineMs).toBe(600);
    const outboxOps = right.readOutbox(20).map((e) => [e.key.decode(), e.op]);
    expect(outboxOps).toContainEqual([["s", "c"], "expire"]);

    // Reap remaining kB at t = 600 -> kvBytes returns to exact 0 and nextDeadlineMs becomes null
    const rReap2 = right.reapExpired(600, 10);
    expect(rReap2.reaped.map((e) => e.key.decode())).toEqual([["s", "b"]]);
    expect(rReap2.nextDeadlineMs).toBeNull();
    expect(right.kvBytes()).toBe(0);
  });

  test("secondary index removes expired primary rows when outbox expire event is drained", async () => {
    const primaryHost = createSqliteHost();
    const primaryCore = new KeystoneShardCore(ShardId.parse("p0"), primaryHost.sql, primaryHost.tx);
    primaryCore.initRoot(TableName.parse("tokens"));
    primaryCore.enableOutbox();

    const indexHost = createSqliteHost();
    const indexCore = new KeystoneShardCore(ShardId.parse("i0"), indexHost.sql, indexHost.tx);
    indexCore.initRoot(TableName.parse("tokens__idx_by_user"));

    const wrapCore = (core: KeystoneShardCore) => ({
      async put(
        key: TupleKey | OrderedTerm,
        value: JsonValue,
        opts?: {
          ifAbsent?: true;
          expected?: JsonValue;
          recordOutbox?: boolean;
          expiresAtMs?: number;
        },
      ) {
        const expected =
          opts?.ifAbsent === true
            ? null
            : opts?.expected !== undefined
              ? EncodedValue.encode(opts.expected)
              : undefined;
        const res = core.put(OrderedTerm.from(key), EncodedValue.encode(value), expected, {
          nowMs: 1_000,
          ...(opts?.recordOutbox !== undefined ? { recordOutbox: opts.recordOutbox } : {}),
          ...(opts?.expiresAtMs !== undefined ? { expiresAtMs: opts.expiresAtMs } : {}),
        });
        if (!res.ok) throw new Error(res.code);
        return {
          swapped: res.swapped,
          value: res.value?.decode(),
          previous: res.previous?.decode(),
          ...(res.version !== undefined ? { version: res.version } : {}),
          ...(res.expiresAtMs !== undefined ? { expiresAtMs: res.expiresAtMs } : {}),
        };
      },
      async get(key: TupleKey | OrderedTerm) {
        const res = core.get(OrderedTerm.from(key), 1_000);
        if (!res.ok) throw new Error(res.code);
        return res.found
          ? { found: true as const, value: res.value.decode(), version: res.version }
          : { found: false as const, value: undefined };
      },
      async rm(
        key: TupleKey | OrderedTerm,
        opts?: { expected?: JsonValue; recordOutbox?: boolean },
      ) {
        const res = core.rm(
          OrderedTerm.from(key),
          opts?.expected !== undefined ? EncodedValue.encode(opts.expected) : undefined,
          {
            nowMs: 1_000,
            ...(opts?.recordOutbox !== undefined ? { recordOutbox: opts.recordOutbox } : {}),
          },
        );
        if (!res.ok) throw new Error(res.code);
        return {
          deleted: res.deleted,
          previous: res.previous?.decode(),
          ...(res.version !== undefined ? { version: res.version } : {}),
        };
      },
      async scan(target: TupleKey | ScanCursor, opts?: { limit?: number }) {
        const cursor =
          target instanceof ScanCursor ? target.start : OrderedTerm.encode(target).toCursor();
        const end =
          target instanceof ScanCursor ? target.end : resolvePrefixBounds(target).endBound;
        const page = core.scanPage(cursor, end, opts?.limit ?? 100, "asc", undefined, 1_000);
        if (!page.ok) throw new Error(page.code);
        return {
          entries: page.entries.map((e) => ({ key: e.key, value: e.value.decode() })),
          cursor: null,
        };
      },
    });

    const indexed = new KeystoneIndexedTable({
      name: "tokens",
      primary: wrapCore(primaryCore),
      openIndexTable: () => wrapCore(indexCore),
      indexes: {
        byUser: {
          name: "by_user",
          project: (_pk, val) => {
            if (typeof val === "object" && val !== null && !Array.isArray(val) && "user" in val) {
              const user = val["user"];
              if (typeof user === "string") {
                return [{ key: [user] }];
              }
            }
            return [];
          },
        },
      },
      syncFastPath: false,
      listShards: async () => [ShardId.parse("p0")],
      shardOutbox: () => ({
        readOutbox: async (limit) => primaryCore.readOutbox(limit).map(toWireOutboxEntry),
        ackOutbox: async (seqs) => primaryCore.ackOutbox(seqs),
      }),
    });

    await indexed.markIndexReady("byUser");
    await indexed.put(["tok", "t1"], { user: "alice" }, { expiresAtMs: 2_000 });
    await indexed.drainOutbox();
    const before = await indexed.queryIndex("byUser", ["alice"]);
    expect(before.entries.map((e) => e.primaryKey)).toEqual([["tok", "t1"]]);

    // Advance time to t = 2_000, reap expired row, drain outbox -> secondary index entry MUST vanish!
    const reap = primaryCore.reapExpired(2_000, 10);
    expect(reap.reaped.length).toBe(1);
    await indexed.drainOutbox();
    const after = await indexed.queryIndex("byUser", ["alice"]);
    expect(after.entries).toEqual([]);
  });

  test("fast-check: randomized TTL put/CAS/rm/tick/reap/split matches exact oracle and exact kvBytes", () => {
    const keys: TupleKey[] = [
      ["k", 0],
      ["k", 1],
      ["k", 2],
      ["k", 3],
    ];
    const terms = keys.map((k) => OrderedTerm.encode(k));

    const opArb = fc.oneof(
      fc.record({
        kind: fc.constant("put_ttl" as const),
        k: fc.integer({ min: 0, max: 3 }),
        v: fc.integer({ min: 0, max: 5 }),
        ttl: fc.integer({ min: 1, max: 5 }),
      }),
      fc.record({
        kind: fc.constant("put_if_absent" as const),
        k: fc.integer({ min: 0, max: 3 }),
        v: fc.integer({ min: 0, max: 5 }),
        ttl: fc.integer({ min: 1, max: 5 }),
      }),
      fc.record({
        kind: fc.constant("put_expected" as const),
        k: fc.integer({ min: 0, max: 3 }),
        exp: fc.integer({ min: 0, max: 5 }),
        v: fc.integer({ min: 0, max: 5 }),
        ttl: fc.integer({ min: 1, max: 5 }),
      }),
      fc.record({
        kind: fc.constant("rm" as const),
        k: fc.integer({ min: 0, max: 3 }),
      }),
      fc.record({ kind: fc.constant("tick" as const), dt: fc.integer({ min: 1, max: 3 }) }),
      fc.record({ kind: fc.constant("reap" as const) }),
    );

    fc.assert(
      fc.property(fc.array(opArb, { minLength: 10, maxLength: 50 }), (ops) => {
        const host = createSqliteHost();
        const shard = new KeystoneShardCore(ShardId.parse("s0"), host.sql, host.tx);
        shard.initRoot(TableName.parse("fuzz"));

        let now = 1_000;
        const oracle = new Map<number, { value: number; expiresAt: number | null }>();

        const liveVal = (k: number): number | null => {
          const row = oracle.get(k);
          if (row === undefined) return null;
          if (row.expiresAt !== null && row.expiresAt <= now) return null;
          return row.value;
        };

        for (const op of ops) {
          if (op.kind === "tick") {
            now += op.dt;
          } else if (op.kind === "put_ttl") {
            const exp = now + op.ttl;
            const res = shard.put(terms[op.k]!, EncodedValue.encode(op.v), undefined, {
              nowMs: now,
              expiresAtMs: exp,
            });
            expect(res.ok && res.swapped).toBe(true);
            oracle.set(op.k, { value: op.v, expiresAt: exp });
          } else if (op.kind === "put_if_absent") {
            const exp = now + op.ttl;
            const res = shard.put(terms[op.k]!, EncodedValue.encode(op.v), null, {
              nowMs: now,
              expiresAtMs: exp,
            });
            const wasAbsent = liveVal(op.k) === null;
            expect(res.ok && res.swapped).toBe(wasAbsent);
            if (wasAbsent) {
              oracle.set(op.k, { value: op.v, expiresAt: exp });
            }
          } else if (op.kind === "put_expected") {
            const exp = now + op.ttl;
            const res = shard.put(
              terms[op.k]!,
              EncodedValue.encode(op.v),
              EncodedValue.encode(op.exp),
              { nowMs: now, expiresAtMs: exp },
            );
            const matched = liveVal(op.k) === op.exp;
            expect(res.ok && res.swapped).toBe(matched);
            if (matched) {
              oracle.set(op.k, { value: op.v, expiresAt: exp });
            }
          } else if (op.kind === "rm") {
            const res = shard.rm(terms[op.k]!, undefined, { nowMs: now });
            const wasLive = liveVal(op.k) !== null;
            expect(res.ok && res.deleted).toBe(wasLive);
            if (wasLive) {
              oracle.delete(op.k);
            }
          } else if (op.kind === "reap") {
            shard.reapExpired(now, 10);
            for (const [k, row] of oracle.entries()) {
              if (row.expiresAt !== null && row.expiresAt <= now) {
                oracle.delete(k);
              }
            }
          }

          // Check every key matches oracle + count matches + kvBytes exact
          let expectedLiveCount = 0;
          for (let i = 0; i < 4; i += 1) {
            const expected = liveVal(i);
            const got = shard.get(terms[i]!, now);
            expect(got.ok).toBe(true);
            if (expected === null) {
              expect(got.ok && !got.found).toBe(true);
            } else {
              expectedLiveCount += 1;
              expect(got.ok && got.found && got.value.decode() === expected).toBe(true);
            }
          }
          const cnt = shard.countRange(OrderedTerm.EMPTY.toCursor(), null, undefined, now);
          expect(cnt.ok && cnt.count === expectedLiveCount).toBe(true);

          const rawRow = host.db
            .query("SELECT COALESCE(SUM(LENGTH(key) + LENGTH(value)), 0) AS b FROM keystone_kv")
            .get() as { b: number };
          expect(shard.kvBytes()).toBe(rawRow.b);
        }
      }),
      { numRuns: 40 },
    );
  });
});

describe("Split-Safe Watch Log & KeystoneWatchStream", () => {
  test("bounded watch log trims oldest entries and trips compaction fence cleanly", () => {
    const host = createSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("s0"), host.sql, host.tx);
    shard.initRoot(TableName.parse("watch"));

    for (let i = 1; i <= 5; i += 1) {
      shard.put(OrderedTerm.encode(["w", i]), EncodedValue.encode(i), undefined, {
        nowMs: 1_000,
        watchLogMaxRows: 3,
      });
    }

    // Only versions 3, 4, 5 retained; compacted through 2
    expect(shard.watchCompactedThrough()).toBe(LamportVersion.parse(2));
    const compacted = shard.readWatchLogSince(LamportVersion.parse(1), OrderedTerm.EMPTY, null);
    expect(compacted).toEqual({ compacted: true, currentVersion: LamportVersion.parse(5) });

    const replay = shard.readWatchLogSince(LamportVersion.parse(2), OrderedTerm.EMPTY, null);
    expect(replay.compacted).toBe(false);
    if (!replay.compacted) {
      expect(replay.events.map((e) => e.version)).toEqual([
        LamportVersion.parse(3),
        LamportVersion.parse(4),
        LamportVersion.parse(5),
      ]);
    }
  });

  test("KeystoneWatchStream performs FIFO split handoff with zero gaps and monotonic per-key versions", async () => {
    const s0 = ShardId.parse("shard-0");
    const s1 = ShardId.parse("shard-1");
    const cache = new IsolateRouteCache(s0);
    const sockets = new Map<ShardId, InMemoryWatchSocket>();
    const queries = new Map<ShardId, ShardWatchQuery>();

    const stream = await KeystoneWatchStream.open({
      prefix: OrderedTerm.encode(["jobs"]),
      endBound: resolvePrefixBounds(["jobs"]).endBound,
      cache,
      openShardWatch: async (shardId, query) => {
        queries.set(shardId, query);
        const sock = new InMemoryWatchSocket(() => {
          sock.emitFrame({
            type: "ready",
            shardId,
            loHex: shardId === s1 ? OrderedTerm.encode(["jobs", "m"]).toHex() : "",
            hiHex: null,
            rightShardId: null,
            currentVersion: shardId === s1 ? 3 : 0,
          });
          // Simulate R replaying an event committed after resumeVersion once accepted
          if (shardId === s1 && query.afterVersion === LamportVersion.parse(2)) {
            sock.emitFrame({
              type: "event",
              shardId: s1,
              keyHex: OrderedTerm.encode(["jobs", "z"]).toHex(),
              op: "put",
              version: 3,
              value: { status: "running" },
            });
          }
        });
        sockets.set(shardId, sock);
        return sock as unknown as WebSocket;
      },
    });

    const iter = stream[Symbol.asyncIterator]();
    const sock0 = sockets.get(s0)!;

    // 1. Live events on shard 0 up to split version 2
    sock0.emitFrame({
      type: "event",
      shardId: s0,
      keyHex: OrderedTerm.encode(["jobs", "a"]).toHex(),
      op: "put",
      version: 1,
      value: { status: "queued" },
    });
    sock0.emitFrame({
      type: "event",
      shardId: s0,
      keyHex: OrderedTerm.encode(["jobs", "z"]).toHex(),
      op: "put",
      version: 2,
      value: { status: "queued" },
    });
    // 2. Duplicate replay of version 1 must be ignored (strict monotonicity!)
    sock0.emitFrame({
      type: "event",
      shardId: s0,
      keyHex: OrderedTerm.encode(["jobs", "a"]).toHex(),
      op: "put",
      version: 1,
      value: { status: "stale" },
    });
    // 3. Split frame arrives in FIFO order after version 2 -> attaches to s1 with afterVersion = 2!
    sock0.emitFrame({
      type: "split",
      shardId: s0,
      splitKeyHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
      rightShardId: s1,
      resumeVersion: 2,
    });

    const received: WatchEvent[] = [];
    for (let i = 0; i < 3; i += 1) {
      const next = await iter.next();
      expect(next.done).toBe(false);
      received.push(next.value);
    }

    expect(queries.get(s1)?.afterVersion).toBe(LamportVersion.parse(2));
    expect(received).toMatchObject([
      { type: "put", key: ["jobs", "a"], value: { status: "queued" }, version: 1 },
      { type: "put", key: ["jobs", "z"], value: { status: "queued" }, version: 2 },
      { type: "put", key: ["jobs", "z"], value: { status: "running" }, version: 3 },
    ]);

    // 4. Compaction fence propagates as resync_required
    sockets.get(s1)!.emitFrame({
      type: "resync_required",
      shardId: s1,
      currentVersion: 99,
      reason: "compacted",
    });
    const resync = await iter.next();
    expect(resync.done).toBe(false);
    expect(resync.value).toEqual({
      type: "resync_required",
      shardId: s1,
      currentVersion: LamportVersion.parse(99),
      reason: "compacted",
    });

    await stream[Symbol.asyncDispose]();
    expect(sock0.closed).toBe(true);
    expect(sockets.get(s1)?.closed).toBe(true);
  });

  test("KeystoneWatchStream prunes left socket when watched prefix moves wholly right and chases ready.rightShardId on cold cache", async () => {
    const s0 = ShardId.parse("shard-0");
    const s1 = ShardId.parse("shard-1");

    // Case 1: Watching ["jobs", "z"] when shard-0 splits at ["jobs", "m"] -> shard-0 socket closes immediately!
    const cache1 = new IsolateRouteCache(s0);
    const sockets1 = new Map<ShardId, InMemoryWatchSocket>();
    const stream1 = await KeystoneWatchStream.open({
      prefix: OrderedTerm.encode(["jobs", "z"]),
      endBound: resolvePrefixBounds(["jobs", "z"]).endBound,
      cache: cache1,
      openShardWatch: async (shardId) => {
        const sock = new InMemoryWatchSocket(() => {
          sock.emitFrame({
            type: "ready",
            shardId,
            loHex: shardId === s1 ? OrderedTerm.encode(["jobs", "m"]).toHex() : "",
            hiHex: null,
            rightShardId: null,
            currentVersion: 5,
          });
        });
        sockets1.set(shardId, sock);
        return sock as unknown as WebSocket;
      },
    });
    sockets1.get(s0)!.emitFrame({
      type: "split",
      shardId: s0,
      splitKeyHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
      rightShardId: s1,
      resumeVersion: 5,
    });
    await Promise.resolve();
    expect(sockets1.get(s0)?.closed).toBe(true);
    expect(sockets1.has(s1)).toBe(true);
    expect(sockets1.get(s1)?.closed).toBe(false);
    stream1.close();

    // Case 2: Cold cache (only knows shard-0) subscribing to ["jobs"] chases ready.rightShardId -> open() awaits s1 ready!
    const cache2 = new IsolateRouteCache(s0);
    const sockets2 = new Map<ShardId, InMemoryWatchSocket>();
    const stream2 = await KeystoneWatchStream.open({
      prefix: OrderedTerm.encode(["jobs"]),
      endBound: resolvePrefixBounds(["jobs"]).endBound,
      cache: cache2,
      openShardWatch: async (shardId) => {
        const sock = new InMemoryWatchSocket(() => {
          if (shardId === s0) {
            sock.emitFrame({
              type: "ready",
              shardId: s0,
              loHex: "",
              hiHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
              rightShardId: s1,
              currentVersion: 10,
            });
          } else {
            sock.emitFrame({
              type: "ready",
              shardId: s1,
              loHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
              hiHex: null,
              rightShardId: null,
              currentVersion: 10,
            });
          }
        });
        sockets2.set(shardId, sock);
        return sock as unknown as WebSocket;
      },
    });
    // Both shards are ALREADY ready the instant open() resolves — no microtask race!
    expect(sockets2.has(s0)).toBe(true);
    expect(sockets2.has(s1)).toBe(true);
    expect(sockets2.get(s0)?.closed).toBe(false);
    expect(sockets2.get(s1)?.closed).toBe(false);
    stream2.close();
  });

  test("KeystoneWatchStream.open() awaits async MOVED redirect + transient retry before resolving, and reconnects unexpected drops with afterVersion", async () => {
    const s0 = ShardId.parse("shard-0");
    const s1 = ShardId.parse("shard-1");
    const cache = new IsolateRouteCache(s0);
    const sockets = new Map<ShardId, InMemoryWatchSocket>();
    let s1Attempts = 0;
    const s1Queries: ShardWatchQuery[] = [];

    const stream = await KeystoneWatchStream.open({
      prefix: OrderedTerm.encode(["jobs", "z"]),
      endBound: resolvePrefixBounds(["jobs", "z"]).endBound,
      cache,
      openShardWatch: async (shardId, query) => {
        if (shardId === s1) {
          s1Attempts += 1;
          s1Queries.push(query);
          // First attempt transiently fails (simulating 503 Shard not ready mid-split settle)
          if (s1Attempts === 1) {
            throw new Error("Shard not ready");
          }
        }
        const sock = new InMemoryWatchSocket(() => {
          setTimeout(() => {
            if (shardId === s0) {
              sock.emitFrame({
                type: "moved",
                shardId: s0,
                splitKeyHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
                rightShardId: s1,
              });
            } else {
              sock.emitFrame({
                type: "ready",
                shardId: s1,
                loHex: OrderedTerm.encode(["jobs", "m"]).toHex(),
                hiHex: null,
                rightShardId: null,
                currentVersion: 10,
              });
              if (query.afterVersion === LamportVersion.parse(11)) {
                sock.emitFrame({
                  type: "event",
                  shardId: s1,
                  keyHex: OrderedTerm.encode(["jobs", "z"]).toHex(),
                  op: "put",
                  version: 12,
                  value: { phase: "replayed-after-drop" },
                });
              }
            }
          }, 5);
        });
        sockets.set(shardId, sock);
        return sock as unknown as WebSocket;
      },
    });

    // open() MUST have waited through async MOVED + retry until s1 was ready!
    expect(s1Attempts).toBe(2);
    expect(sockets.get(s0)?.closed).toBe(true);
    expect(sockets.get(s1)?.closed).toBe(false);

    // Deliver v=11 on s1, then simulate unexpected socket drop -> must auto-reconnect with afterVersion=11!
    const iter = stream[Symbol.asyncIterator]();
    const s1FirstSock = sockets.get(s1)!;
    s1FirstSock.emitFrame({
      type: "event",
      shardId: s1,
      keyHex: OrderedTerm.encode(["jobs", "z"]).toHex(),
      op: "put",
      version: 11,
      value: { phase: "before-drop" },
    });
    const ev1 = await iter.next();
    expect(ev1.value).toMatchObject({ type: "put", value: { phase: "before-drop" }, version: 11 });

    // Unexpected close triggers automatic reconnect with afterVersion = 11 -> replays v=12!
    s1FirstSock.close();
    const ev2 = await iter.next();
    expect(ev2.value).toMatchObject({
      type: "put",
      value: { phase: "replayed-after-drop" },
      version: 12,
    });
    expect(s1Queries.at(-1)?.afterVersion).toBe(LamportVersion.parse(11));

    stream.close();
  });

  test("concurrent left-half writes during beginSplit -> copyToRightShard do not advance R's resumeVersion past R's initial versionClock", () => {
    const leftHost = createSqliteHost();
    const rightHost = createSqliteHost();
    const left = new KeystoneShardCore(ShardId.parse("s0"), leftHost.sql, leftHost.tx);
    const right = new KeystoneShardCore(ShardId.parse("s1"), rightHost.sql, rightHost.tx);
    left.initRoot(TableName.parse("skew"));

    // Seed 2 keys (v=1, v=2)
    left.put(OrderedTerm.encode(["k", "a"]), EncodedValue.encode("a0"), undefined, { nowMs: 100 });
    left.put(OrderedTerm.encode(["k", "z"]), EncodedValue.encode("z0"), undefined, { nowMs: 100 });
    expect(left.versionClock()).toBe(LamportVersion.parse(2));

    // Phase 1: beginSplit at ["k", "m"] captures versionClock = 2
    const payload = left.beginSplit(ShardId.parse("s1"), OrderedTerm.encode(["k", "m"]));
    expect(payload).not.toBeNull();
    expect(payload?.versionClock).toBe(LamportVersion.parse(2));

    // Concurrent left-half writes during split copy advance left.versionClock to 4!
    left.put(OrderedTerm.encode(["k", "a"]), EncodedValue.encode("a1"), undefined, { nowMs: 101 });
    left.put(OrderedTerm.encode(["k", "a"]), EncodedValue.encode("a2"), undefined, { nowMs: 102 });
    expect(left.versionClock()).toBe(LamportVersion.parse(4));

    // Phase 2: right receives split copy with initial versionClock = 2 (NOT 4!)
    const copied = right.applySplitCopy(payload!, "skew");
    expect(copied).toEqual({
      applied: true,
      matches: true,
      versionClock: LamportVersion.parse(2),
    });

    // Phase 3: commitSplit on left (left.versionClock is 4, but resumeVersion MUST use copied.versionClock = 2!)
    const notice = left.commitSplit(ShardId.parse("s1"));
    expect(notice).not.toBeNull();

    // Right receives 2 post-split writes (v=3, v=4): replaying from copied.versionClock = 2 sees BOTH!
    right.put(OrderedTerm.encode(["k", "z"]), EncodedValue.encode("z1"), undefined, { nowMs: 103 });
    right.put(OrderedTerm.encode(["k", "z"]), EncodedValue.encode("z2"), undefined, { nowMs: 104 });

    const replay = right.readWatchLogSince(copied.versionClock, OrderedTerm.EMPTY, null);
    expect(replay.compacted).toBe(false);
    if (!replay.compacted) {
      expect(replay.events.map((e) => e.version)).toEqual([
        LamportVersion.parse(3),
        LamportVersion.parse(4),
      ]);
      expect(replay.events.map((e) => e.value?.decode())).toEqual(["z1", "z2"]);
    }
  });

  test("ShardWatchHub dispatches exact/prefix/root in O(depth) with zero hot-path attachment I/O and hydrates cleanly after hibernation", () => {
    class MockHibernatableSocket {
      attachment: unknown = null;
      serializeCalls = 0;
      deserializeCalls = 0;
      readonly sent: string[] = [];
      closed = false;

      send(data: string): void {
        if (this.closed) throw new Error("closed");
        this.sent.push(data);
      }

      close(): void {
        this.closed = true;
      }

      serializeAttachment(value: unknown): void {
        this.serializeCalls += 1;
        this.attachment = value;
      }

      deserializeAttachment(): unknown {
        this.deserializeCalls += 1;
        return this.attachment;
      }
    }

    const accepted: MockHibernatableSocket[] = [];
    const makeCtx = (): WatchHubContext => ({
      id: { toString: () => "shard-hub-0" } as DurableObjectId,
      acceptWebSocket: () => undefined,
      getWebSockets: () => accepted as unknown as WebSocket[],
      setWebSocketAutoResponse: () => undefined,
    });

    const hub = new ShardWatchHub(makeCtx());

    // Register 5,000 disjoint exact-key watchers + 1 prefix watcher ["jobs"] + 1 root watcher []
    for (let i = 0; i < 5_000; i += 1) {
      const sock = new MockHibernatableSocket();
      accepted.push(sock);
      const b = resolvePrefixBounds(["jobs", `k-${i}`]);
      hub.register(sock as unknown as WebSocket, {
        prefixHex: b.prefix.toHex(),
        endHex: b.endBound?.toHex() ?? null,
        lastVersion: 0,
      });
    }
    const prefixSock = new MockHibernatableSocket();
    accepted.push(prefixSock);
    const prefixBounds = resolvePrefixBounds(["jobs"]);
    hub.register(prefixSock as unknown as WebSocket, {
      prefixHex: prefixBounds.prefix.toHex(),
      endHex: prefixBounds.endBound?.toHex() ?? null,
      lastVersion: 0,
    });
    const rootSock = new MockHibernatableSocket();
    accepted.push(rootSock);
    hub.register(rootSock as unknown as WebSocket, {
      prefixHex: "",
      endHex: null,
      lastVersion: 0,
    });

    expect(hub.activeCount()).toBe(5_002);

    // Broadcast to ["jobs", "k-42"] -> hits ONLY k-42, prefixSock, and rootSock; ZERO hot-path serialize/deserialize!
    hub.broadcastEvent({
      version: LamportVersion.parse(1),
      key: OrderedTerm.encode(["jobs", "k-42"]),
      op: "put",
      value: EncodedValue.encode({ ok: true }),
      expiresAtMs: null,
    });
    expect(accepted[42]?.sent.length).toBe(1);
    expect(accepted[43]?.sent.length).toBe(0);
    expect(prefixSock.sent.length).toBe(1);
    expect(rootSock.sent.length).toBe(1);
    // Each socket serialized ONLY once (at register), NEVER during broadcastEvent!
    expect(accepted[42]?.serializeCalls).toBe(1);
    expect(accepted[42]?.deserializeCalls).toBe(0);
    expect(accepted[43]?.deserializeCalls).toBe(0);

    // Simulate DO hibernation + wake: brand-new ShardWatchHub hydrates lazily ONCE from getWebSockets()
    const wokenHub = new ShardWatchHub(makeCtx());
    wokenHub.broadcastEvent({
      version: LamportVersion.parse(2),
      key: OrderedTerm.encode(["jobs", "k-42"]),
      op: "rm",
      value: null,
      expiresAtMs: null,
    });
    expect(accepted[42]?.sent.length).toBe(2);
    expect(prefixSock.sent.length).toBe(2);
    expect(rootSock.sent.length).toBe(2);
    expect(accepted[43]?.deserializeCalls).toBe(1); // hydrated ONCE on wake

    // Second write after wake performs ZERO additional deserializeAttachment() calls!
    wokenHub.broadcastEvent({
      version: LamportVersion.parse(3),
      key: OrderedTerm.encode(["jobs", "k-42"]),
      op: "put",
      value: EncodedValue.encode({ v: 3 }),
      expiresAtMs: null,
    });
    expect(accepted[42]?.sent.length).toBe(3);
    expect(accepted[43]?.deserializeCalls).toBe(1);
    expect(accepted[42]?.serializeCalls).toBe(1);
  });
});
