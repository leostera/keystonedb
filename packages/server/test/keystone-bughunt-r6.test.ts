// Round 6 TDD repros — written BEFORE fixing any code (RED -> GREEN).
// Every test below MUST fail on unpatched code and pass after the fix:
// - R6-BUG 1: Watch reconnect cross-shard Lamport clock mismatch silently drops R's writes
// - R6-BUG 2: Repeated sub-threshold writes + DO evictions drift kv_bytes to ~0, bypassing maxBytes
// - R6-BUG 3: batchPut() duplicate-key overload lets item1 jump ahead of item0, inverting final value
// - R6-BUG 4 (Modes A, B, C): KeystoneIndexedTable partial failure + outbox retry causes permanent missing/zombie entries

import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  IsolateRouteCache,
  KeystoneClient,
  KeystoneIndexedTable,
  KeystoneWatchStream,
  resolvePrefixBounds,
  type KeystoneClientOptions,
  type KeystoneIndexableTable,
  type PutOptions,
  type RmOptions,
} from "@keystonedb/client";
import {
  Cursor,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  toWireOutboxEntry,
  type JsonObject,
  type JsonValue,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type ScanDirection,
  type TupleKey,
  type WatchServerFrame,
} from "@keystonedb/shared";
import { KeystoneShardCore } from "../src/core.js";

function createSqliteHost(): {
  readonly db: Database;
  readonly sql: KeystoneSqlStorage;
  readonly tx: KeystoneTransactionHost;
} {
  const db = new Database(":memory:");
  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      const isRead = /^\s*(SELECT|PRAGMA|WITH)\b/i.test(query);
      if (isRead) {
        const rows = stmt.all(...(bindings as never[])) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) throw new Error(`Expected 1 row for query: ${query}`);
            return first;
          },
        };
      }
      stmt.run(...(bindings as never[]));
      return {
        toArray: () => [],
        one: () => {
          throw new Error(`Statement returned no rows: ${query}`);
        },
      };
    },
  };
  let txDepth = 0;
  const tx: KeystoneTransactionHost = {
    transactionSync<T>(closure: () => T): T {
      if (txDepth > 0) {
        const sp = `sp_${txDepth}`;
        txDepth += 1;
        db.exec(`SAVEPOINT ${sp}`);
        try {
          const res = closure();
          db.exec(`RELEASE SAVEPOINT ${sp}`);
          return res;
        } catch (err) {
          db.exec(`ROLLBACK TO SAVEPOINT ${sp}`);
          db.exec(`RELEASE SAVEPOINT ${sp}`);
          throw err;
        } finally {
          txDepth -= 1;
        }
      }
      txDepth += 1;
      db.exec("BEGIN IMMEDIATE");
      try {
        const res = closure();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      } finally {
        txDepth -= 1;
      }
    },
  };
  return { db, sql, tx };
}

class FakeWatchSocket {
  private readonly listeners = new Map<string, Array<(ev: { data?: string }) => void>>();
  closed = false;
  private onAccept: (() => void) | null = null;

  constructor(onAccept?: () => void) {
    this.onAccept = onAccept ?? null;
  }

  addEventListener(type: string, fn: (ev: { data?: string }) => void): void {
    const arr = this.listeners.get(type) ?? [];
    arr.push(fn);
    this.listeners.set(type, arr);
  }

  accept(): void {
    const fn = this.onAccept;
    this.onAccept = null;
    fn?.();
  }

  emit(type: string, data?: string): void {
    const arr = this.listeners.get(type)?.slice() ?? [];
    for (const fn of arr) {
      fn(data !== undefined ? { data } : {});
    }
  }

  sendFrame(frame: WatchServerFrame): void {
    this.emit("message", JSON.stringify(frame));
  }

  close(): void {
    this.closed = true;
  }
}

function createShardClient(
  core: KeystoneShardCore,
  shardId: ShardId,
  opts?: { readonly getMaxBytes?: () => number | undefined },
): KeystoneClient {
  const stub: ReturnType<KeystoneClientOptions["getShard"]> = {
    put: async (key, value, expected, _issuedAt, recordOutbox, expiresAtMs) => {
      const parsedExpected =
        expected === undefined
          ? undefined
          : expected === null
            ? null
            : EncodedValue.parse(expected);
      const maxBytes = opts?.getMaxBytes?.();
      const res = core.put(OrderedTerm.parse(key), EncodedValue.parse(value), parsedExpected, {
        ...(maxBytes !== undefined ? { maxBytes } : {}),
        ...(recordOutbox !== undefined ? { recordOutbox } : {}),
        ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
      });
      if (!res.ok) {
        if (res.code === "MOVED") {
          return {
            ok: false,
            code: "MOVED",
            splitKey: res.splitKey.toBytes(),
            rightShardId: res.rightShardId,
          };
        }
        return res;
      }
      return {
        ok: true,
        swapped: res.swapped,
        value: res.value !== null ? res.value.toBytes() : null,
        previous: res.previous !== null ? res.previous.toBytes() : null,
        ...(res.version !== undefined ? { version: res.version } : {}),
        ...(res.expiresAtMs !== undefined ? { expiresAtMs: res.expiresAtMs } : {}),
      };
    },
    batchPut: async (entries) => {
      const maxBytes = opts?.getMaxBytes?.();
      const res = core.batchPut(
        entries.map((e) => ({
          key: OrderedTerm.parse(e.key),
          value: EncodedValue.parse(e.value),
          ...(e.expected !== undefined
            ? { expected: e.expected === null ? null : EncodedValue.parse(e.expected) }
            : {}),
          ...(e.recordOutbox !== undefined ? { recordOutbox: e.recordOutbox } : {}),
          ...(e.expiresAtMs !== undefined ? { expiresAtMs: e.expiresAtMs } : {}),
        })),
        maxBytes !== undefined ? { maxBytes } : undefined,
      );
      return res.map((r) => {
        if (!r.ok) {
          if (r.code === "MOVED") {
            return {
              ok: false,
              code: "MOVED",
              splitKey: r.splitKey.toBytes(),
              rightShardId: r.rightShardId,
            };
          }
          return r;
        }
        return {
          ok: true,
          swapped: r.swapped,
          value: r.value !== null ? r.value.toBytes() : null,
          previous: r.previous !== null ? r.previous.toBytes() : null,
          ...(r.version !== undefined ? { version: r.version } : {}),
          ...(r.expiresAtMs !== undefined ? { expiresAtMs: r.expiresAtMs } : {}),
        };
      });
    },
    get: async (key) => {
      const res = core.get(OrderedTerm.parse(key));
      if (!res.ok) {
        if (res.code === "MOVED") {
          return {
            ok: false,
            code: "MOVED",
            splitKey: res.splitKey.toBytes(),
            rightShardId: res.rightShardId,
          };
        }
        return res;
      }
      if (!res.found) return { ok: true, found: false };
      return {
        ok: true,
        found: true,
        value: res.value.toBytes(),
        version: res.version,
        ...(res.expiresAtMs !== undefined ? { expiresAtMs: res.expiresAtMs } : {}),
      };
    },
    rm: async (key, expected, _issuedAt, recordOutbox) => {
      const parsedExpected = expected !== undefined ? EncodedValue.parse(expected) : undefined;
      const res = core.rm(
        OrderedTerm.parse(key),
        parsedExpected,
        recordOutbox !== undefined ? { recordOutbox } : undefined,
      );
      if (!res.ok) {
        if (res.code === "MOVED") {
          return {
            ok: false,
            code: "MOVED",
            splitKey: res.splitKey.toBytes(),
            rightShardId: res.rightShardId,
          };
        }
        return res;
      }
      return {
        ok: true,
        deleted: res.deleted,
        previous: res.previous !== null ? res.previous.toBytes() : null,
        ...(res.version !== undefined ? { version: res.version } : {}),
      };
    },
    scanPage: async (
      cursor: Uint8Array,
      endBound: Uint8Array | null,
      limit: number,
      _issuedAt?: number,
      _traceId?: number,
      direction?: ScanDirection,
    ) => {
      const res = core.scanPage(
        Cursor.fromBytes(cursor),
        endBound !== null ? Cursor.fromBytes(endBound) : null,
        limit,
        direction ?? "asc",
      );
      if (!res.ok) {
        if (res.code === "MOVED") {
          return {
            ok: false,
            code: "MOVED",
            splitKey: res.splitKey.toBytes(),
            rightShardId: res.rightShardId,
          };
        }
        return res;
      }
      return {
        ok: true,
        entries: res.entries.map((e) => ({ key: e.key.toBytes(), value: e.value.toBytes() })),
        nextCursor: res.nextCursor !== null ? res.nextCursor.toBytes() : null,
        nextShardId: res.nextShardId,
        shardLo: res.shardLo.toBytes(),
        shardHi: res.shardHi !== null ? res.shardHi.toBytes() : null,
      };
    },
    countRange: async (cursor: Uint8Array, endBound: Uint8Array | null) => {
      const res = core.countRange(
        Cursor.fromBytes(cursor),
        endBound !== null ? Cursor.fromBytes(endBound) : null,
      );
      if (!res.ok) {
        if (res.code === "MOVED") {
          return {
            ok: false,
            code: "MOVED",
            splitKey: res.splitKey.toBytes(),
            rightShardId: res.rightShardId,
          };
        }
        return res;
      }
      return {
        ok: true,
        count: res.count,
        nextCursor: res.nextCursor !== null ? res.nextCursor.toBytes() : null,
        nextShardId: res.nextShardId,
        shardHi: res.shardHi !== null ? res.shardHi.toBytes() : null,
      };
    },
  };
  return new KeystoneClient({
    rootShardId: shardId,
    cache: new IsolateRouteCache(shardId),
    getShard: () => stub,
    onRetryDelay: async () => {},
  });
}

describe("KEYSTONE Round 6 bughunt repros (TDD RED -> GREEN)", () => {
  test("R6-BUG 1A: readWatchLogSince() signals compacted when afterVersion > currentVersion (cross-shard clock ahead)", () => {
    const host = createSqliteHost();
    const shardR = new KeystoneShardCore(ShardId.parse("R"), host.sql, host.tx);
    shardR.initRoot(TableName.parse("t"));
    // R is at versionClock = 5 (events 1..5 in watch_log, compactedThrough = 0).
    for (let i = 1; i <= 5; i += 1) {
      shardR.put(OrderedTerm.encode(["z", i]), EncodedValue.encode(i), undefined, {
        recordWatchLog: true,
      });
    }
    // Caller sends afterVersion = 80 (from L's faster post-split clock!).
    // R MUST NOT silently return { compacted: false, events: [] }!
    const res = shardR.readWatchLogSince(LamportVersion.parse(80), OrderedTerm.EMPTY, null);
    expect(res.compacted).toBe(true);
    expect(res.currentVersion).toBe(LamportVersion.parse(5));
  });

  test("R6-BUG 1B: KeystoneWatchStream reconnect chasing newly discovered sibling R does not forward L's Lamport clock to R", async () => {
    // Setup real L and R cores:
    // 1. L writes 5 keys (v=1..5) and splits at ["m"] -> R (R starts at v=5, watch_compacted_through=5).
    // 2. While watcher is disconnected from L (missed the split frame!):
    //    - L takes 20 left-half writes (L.versionClock = 25)
    //    - R takes 3 right-half writes (R.versionClock = 8: ["z", 1..3] at v=6,7,8)
    // 3. Watcher reconnects to L with L's afterVersion = 25 (e.g. saw L's writes before L split or dropped right before split).
    //    L sends ready(hi=["m"], rightShardId=R).
    //    Watcher discovers R for the FIRST time and MUST either replay R's writes OR emit resync_required for R — NEVER silently drop R's writes!
    const leftHost = createSqliteHost();
    const rightHost = createSqliteHost();
    const leftId = ShardId.parse("L");
    const rightId = ShardId.parse("R");
    const leftCore = new KeystoneShardCore(leftId, leftHost.sql, leftHost.tx);
    const rightCore = new KeystoneShardCore(rightId, rightHost.sql, rightHost.tx);
    leftCore.initRoot(TableName.parse("watch-clock"));

    // Seed L at v=1..4 with keys on both sides, then split at ["m"]
    leftCore.put(OrderedTerm.encode(["a", 1]), EncodedValue.encode(1));
    leftCore.put(OrderedTerm.encode(["a", 2]), EncodedValue.encode(2));
    leftCore.put(OrderedTerm.encode(["z", 0]), EncodedValue.encode(0));
    leftCore.put(OrderedTerm.encode(["z", 1]), EncodedValue.encode(1));

    const mid = OrderedTerm.encode(["m"]);
    const splitPayload = leftCore.beginSplit(rightId, mid);
    expect(splitPayload).not.toBeNull();
    rightCore.applySplitCopy(splitPayload!, "watch-clock");
    leftCore.commitSplit(rightId);

    // Post-split: L advances to v=24; R writes ["z", 2] at v=5, ["z", 3] at v=6 (R.versionClock = 6)
    for (let i = 0; i < 20; i += 1) {
      leftCore.put(OrderedTerm.encode(["a", 10 + i]), EncodedValue.encode(i), undefined, {
        recordWatchLog: true,
      });
    }
    rightCore.put(OrderedTerm.encode(["z", 2]), EncodedValue.encode(2), undefined, {
      recordWatchLog: true,
    });
    rightCore.put(OrderedTerm.encode(["z", 3]), EncodedValue.encode(3), undefined, {
      recordWatchLog: true,
    });

    const cores = new Map<ShardId, KeystoneShardCore>([
      [leftId, leftCore],
      [rightId, rightCore],
    ]);
    const openedQueries: Array<{ shardId: ShardId; afterVersion: number | undefined }> = [];
    let leftConnects = 0;
    let firstLeftSocket: FakeWatchSocket | null = null;

    const bounds = resolvePrefixBounds([]);
    const stream = await KeystoneWatchStream.open({
      prefix: bounds.prefix,
      endBound: bounds.endBound,
      cache: new IsolateRouteCache(leftId),
      openShardWatch: async (shardId, query) => {
        openedQueries.push({ shardId, afterVersion: query.afterVersion });
        const sock = new FakeWatchSocket(() => {
          if (shardId === leftId && leftConnects === 1) {
            // Simulate watcher originally connected to L BEFORE split (saw L at v=24)
            sock.sendFrame({
              type: "ready",
              shardId: leftId,
              loHex: "",
              hiHex: null,
              rightShardId: null,
              currentVersion: 24,
            });
            return;
          }
          const core = cores.get(shardId)!;
          const meta = core.meta();
          if (query.afterVersion !== undefined) {
            const replay = core.readWatchLogSince(
              LamportVersion.parse(query.afterVersion),
              bounds.prefix,
              bounds.endBound,
            );
            if (replay.compacted) {
              sock.sendFrame({
                type: "resync_required",
                shardId,
                currentVersion: replay.currentVersion,
                reason: "compacted",
              });
              return;
            }
            sock.sendFrame({
              type: "ready",
              shardId,
              loHex: meta.lo.toHex(),
              hiHex: meta.hi?.toHex() ?? null,
              rightShardId: meta.rightShardId,
              currentVersion: replay.currentVersion,
            });
            for (const ev of replay.events) {
              sock.sendFrame({
                type: "event",
                shardId,
                keyHex: ev.key.toHex(),
                op: ev.op,
                version: ev.version,
                value: ev.value?.decode() ?? null,
              });
            }
            return;
          }
          sock.sendFrame({
            type: "ready",
            shardId,
            loHex: meta.lo.toHex(),
            hiHex: meta.hi?.toHex() ?? null,
            rightShardId: meta.rightShardId,
            currentVersion: core.versionClock(),
          });
        });
        if (shardId === leftId) {
          leftConnects += 1;
          if (leftConnects === 1) firstLeftSocket = sock;
        }
        return sock as unknown as WebSocket;
      },
    });

    // Drop initial L socket -> triggers reconnect to L with afterVersion=24 -> L reports hi=["m"], rightShardId=R!
    firstLeftSocket!.emit("close");
    await new Promise((r) => setTimeout(r, 20));

    // Must have contacted R, and MUST NOT have forwarded L's afterVersion=24 onto R!
    const rightQuery = openedQueries.find((q) => q.shardId === rightId);
    expect(rightQuery).toBeDefined();
    expect(rightQuery?.afterVersion).not.toBe(24);

    // Stream MUST have surfaced resync_required for R (never silently dropping R's writes!)
    const ev = await Promise.race([
      stream.next(),
      new Promise<"timeout">((r) => setTimeout(() => r("timeout"), 100)),
    ]);
    expect(ev).not.toBe("timeout");
    if (ev !== "timeout" && !ev.done) {
      expect(ev.value.type).toBe("resync_required");
    }
    stream.close();
  });

  test("R6-BUG 2: kv_bytes does not drift to ~0 across repeated sub-threshold writes + DO evictions, preserving maxBytes ceiling", () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("kv-drift-0");
    const initCore = new KeystoneShardCore(shardId, host.sql, host.tx);
    initCore.initRoot(TableName.parse("drift"));

    // Perform 6 DO sessions, each writing 30 rows x 4 KB (~120 KB < 256 KiB delta, 30 < 256 writes)
    // and then evicting the DO cleanly (no explicit flushMeta).
    // Total live data after 6 sessions = 180 rows x ~4 KB = ~720 KB!
    const payload = EncodedValue.encode("x".repeat(4_000));
    for (let session = 0; session < 6; session += 1) {
      const woken = new KeystoneShardCore(shardId, host.sql, host.tx);
      for (let i = 0; i < 30; i += 1) {
        const res = woken.put(OrderedTerm.encode(["s", session, i]), payload, undefined, {
          recordWatchLog: false,
        });
        expect(res.ok && res.swapped).toBe(true);
      }
    }

    // Wake a fresh DO after eviction and check exact kvBytes + maxBytes enforcement (500 KB ceiling)!
    const finalCore = new KeystoneShardCore(shardId, host.sql, host.tx);
    expect(finalCore.kvBytes()).toBeGreaterThan(700_000);

    const over = finalCore.put(OrderedTerm.encode(["s", 99, 0]), payload, undefined, {
      maxBytes: 500_000,
      recordWatchLog: false,
    });
    expect(over.ok).toBe(false);
    if (!over.ok && over.code === "OVERLOADED") {
      expect(over.reason).toBe("SHARD_SIZE_LIMIT");
    }
  });

  test("R6-BUG 3: batchPut() duplicate keys preserve sequential order when item0 hits SHARD_SIZE_LIMIT while item1 fits", async () => {
    const host = createSqliteHost();
    const shardId = ShardId.parse("bp-order-0");
    const core = new KeystoneShardCore(shardId, host.sql, host.tx);
    core.initRoot(TableName.parse("bp"));

    // Seed k with 20 bytes; set maxBytes=200 during first batchPut, then lift maxBytes=10_000 for retries
    // (simulating a shard split/reap freeing space between initial attempt and client retry).
    core.put(OrderedTerm.encode(["k"]), EncodedValue.encode("seed"));
    let maxBytesLimit: number | undefined = 200;
    let putCalls = 0;
    const baseClient = createShardClient(core, shardId, {
      getMaxBytes: () => {
        putCalls += 1;
        // First call (batchPut) sees tight 200-byte ceiling; retries see expanded 10_000-byte ceiling.
        return putCalls === 1 ? maxBytesLimit : 10_000;
      },
    });

    const results = await baseClient.batchPut([
      { key: ["k"], value: "A".repeat(300) }, // item 0: exceeds 200 bytes on batchPut!
      { key: ["k"], value: "final" }, // item 1: fits in 200 bytes!
    ]);

    expect(results[0]?.swapped).toBe(true);
    expect(results[1]?.swapped).toBe(true);

    // Sequential batch semantics: item 1 ("final") MUST win over item 0 ("AAA..."), NEVER inverted!
    const got = await baseClient.get(["k"]);
    expect(got).toMatchObject({ found: true, value: "final" });
  });

  test("R6-BUG 4 (Modes A, B, C): KeystoneIndexedTable recovers cleanly from mid-apply crashes & overtakes on outbox retry", async () => {
    const makeFaultyIndexTable = (inner: KeystoneIndexableTable) => {
      let failPutOnMatch: ((key: TupleKey) => boolean) | null = null;
      let failRmOnMatch: ((key: TupleKey) => boolean) | null = null;
      let failGetOnMatch: ((key: TupleKey) => boolean) | null = null;
      let onBeforePut: ((key: TupleKey) => Promise<void>) | null = null;

      const wrapper: KeystoneIndexableTable = {
        put: async (key: TupleKey, value: JsonValue, options?: PutOptions) => {
          if (onBeforePut !== null) {
            await onBeforePut(key);
          }
          if (failPutOnMatch?.(key)) {
            failPutOnMatch = null;
            throw new Error("injected transient put error");
          }
          return inner.put(key, value, options);
        },
        get: async (key: TupleKey) => {
          if (failGetOnMatch?.(key)) {
            failGetOnMatch = null;
            throw new Error("injected transient get error");
          }
          return inner.get(key);
        },
        rm: async (key: TupleKey, options?: RmOptions) => {
          if (failRmOnMatch?.(key)) {
            failRmOnMatch = null;
            throw new Error("injected transient rm error");
          }
          return inner.rm(key, options);
        },
        scan: (target, options) => inner.scan(target, options),
      };
      return {
        wrapper,
        setFailPut: (fn: ((key: TupleKey) => boolean) | null) => {
          failPutOnMatch = fn;
        },
        setFailRm: (fn: ((key: TupleKey) => boolean) | null) => {
          failRmOnMatch = fn;
        },
        setFailGet: (fn: ((key: TupleKey) => boolean) | null) => {
          failGetOnMatch = fn;
        },
        setOnBeforePut: (fn: ((key: TupleKey) => Promise<void>) | null) => {
          onBeforePut = fn;
        },
      };
    };

    const makeTable = () => {
      const pHost = createSqliteHost();
      const iHost = createSqliteHost();
      const pId = ShardId.parse("p0");
      const iId = ShardId.parse("i0");
      const pCore = new KeystoneShardCore(pId, pHost.sql, pHost.tx);
      const iCore = new KeystoneShardCore(iId, iHost.sql, iHost.tx);
      pCore.initRoot(TableName.parse("primary"));
      iCore.initRoot(TableName.parse("idx"));
      pCore.enableOutbox();
      const pClient = createShardClient(pCore, pId);
      const iClient = createShardClient(iCore, iId);
      const faulty = makeFaultyIndexTable(iClient);
      const indexed = new KeystoneIndexedTable({
        name: "docs",
        primary: pClient,
        syncFastPath: false,
        openIndexTable: () => faulty.wrapper,
        listShards: async () => [pId],
        shardOutbox: () => ({
          readOutbox: async (limit) => pCore.readOutbox(limit).map(toWireOutboxEntry),
          ackOutbox: async (seqs) => pCore.ackOutbox(seqs),
        }),
        indexes: {
          byTag: {
            name: "byTag",
            project: (_pk, value) => {
              if (typeof value !== "object" || value === null || Array.isArray(value)) return [];
              const tags = (value as JsonObject)["tags"];
              if (!Array.isArray(tags)) return [];
              return tags
                .filter((t): t is string => typeof t === "string")
                .map((t) => ({ key: [t] }));
            },
          },
        },
      });
      return { indexed, faulty, pCore, iCore };
    };

    // --- Mode A: v1 wins fence, writes tag "a", crashes before writing tag "b"; outbox retries v1 ---
    {
      const { indexed, faulty } = makeTable();
      await indexed.markIndexReady("byTag");
      await indexed.put(["doc", "1"], { tags: ["a", "b"] });

      faulty.setFailPut((key) => key[0] === "entry" && key[1] === "b");
      let err: unknown = null;
      try {
        await indexed.drainOutbox();
      } catch (e) {
        err = e;
      }
      expect(err).toBeInstanceOf(Error);

      // Outbox retry MUST finish writing tag "b" (not skip because fence.version === 1)!
      await indexed.drainOutbox();
      const qA = await indexed.queryIndex("byTag", ["a"]);
      const qB = await indexed.queryIndex("byTag", ["b"]);
      expect(qA.entries.map((e) => e.primaryKey)).toEqual([["doc", "1"]]);
      expect(qB.entries.map((e) => e.primaryKey)).toEqual([["doc", "1"]]);
    }

    // --- Mode B: v1 wrote ["a", "b"], v2 (rm) wins fence, deletes "a", crashes before deleting "b"; outbox retries v2 ---
    {
      const { indexed, faulty } = makeTable();
      await indexed.markIndexReady("byTag");
      await indexed.put(["doc", "1"], { tags: ["a", "b"] });
      await indexed.drainOutbox();

      await indexed.rm(["doc", "1"]);
      faulty.setFailRm((key) => key[0] === "entry" && key[1] === "b");
      let err: unknown = null;
      try {
        await indexed.drainOutbox();
      } catch (e) {
        err = e;
      }
      expect(err).toBeInstanceOf(Error);

      // Outbox retry MUST finish deleting obsolete tag "b" (not leave a permanent zombie)!
      await indexed.drainOutbox();
      expect((await indexed.queryIndex("byTag", ["a"])).entries).toEqual([]);
      expect((await indexed.queryIndex("byTag", ["b"])).entries).toEqual([]);
    }

    // --- Mode C: v1 wins fence, v2 (rm) overtakes before v1 writes "a", v1 writes "a" then crashes before Step 4; retry of v1 MUST clean zombie "a"! ---
    {
      const { indexed, faulty } = makeTable();
      await indexed.markIndexReady("byTag");
      let overtook = false;

      faulty.setOnBeforePut(async (key) => {
        if (!overtook && key[0] === "entry" && key[1] === "a") {
          overtook = true;
          // v2 (rm) overtakes while v1 is paused right before writing entry "a"
          await indexed.applyProjectionEvent(
            "byTag",
            ["doc", "1"],
            LamportVersion.parse(2),
            "rm",
            null,
          );
          // Inject crash on v1's Step 4 post-write fence re-check!
          faulty.setFailGet((k) => k[0] === "fence");
        }
      });

      let err: unknown = null;
      try {
        await indexed.applyProjectionEvent("byTag", ["doc", "1"], LamportVersion.parse(1), "put", {
          tags: ["a"],
        });
      } catch (e) {
        err = e;
      }
      expect(err).toBeInstanceOf(Error);
      faulty.setOnBeforePut(null);

      // Retry of superseded v1 sees fence.version (2) > 1 and MUST still clean up its zombie entry "a"!
      await indexed.applyProjectionEvent("byTag", ["doc", "1"], LamportVersion.parse(1), "put", {
        tags: ["a"],
      });
      expect((await indexed.queryIndex("byTag", ["a"])).entries).toEqual([]);
    }
  });
});
