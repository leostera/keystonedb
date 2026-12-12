// Regression tests for KEYSTONE Round 5 bughunt findings:
// - R5-BUG 1: ShardWatchHub classifyTuplePrefixDepth matches prefixRange (0xFF end) for O(1) dispatch
// - R5-BUG 2: KeystoneIndexedTable lossless TupleKey serialization (bigint, Uint8Array, nested tuples)
// - R5-BUG 3: KeystoneReadCache respects per-key TTL (expiresAtMs) & bounds generations map
// - R5-BUG 4 & 5: Cold-wake ackOutbox() & beginSplit() hydrate version_clock before deleting/splitting
// - R5-BUG 6: readWatchLogSince() signals compacted when retained events exceed limit
// - R5-BUG 10: DurabilityShard exports outbox memos & fences exportRightSlice/importRightSlice on clones
// - R5-BUG 11: KeystoneIndexedTable.drainOutbox() validates args & supports Symbol.dispose

import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  IsolateRouteCache,
  KeystoneClient,
  KeystoneIndexedTable,
  KeystoneReadCache,
  MemoryReadCacheStore,
  resolvePrefixBounds,
  type GetResult,
  type KeystoneClientOptions,
  type KeystoneIndexableTable,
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
} from "@keystonedb/shared";
import {
  DurabilityShard,
  KeystoneShardCore,
  ShardWatchHub,
  type WatchHubContext,
} from "../src/core.js";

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

function createSingleShardTable(name: string): {
  readonly core: KeystoneShardCore;
  readonly client: KeystoneClient;
  readonly shardId: ShardId;
} {
  const host = createSqliteHost();
  const shardId = ShardId.parse(`shard-${name}`);
  const core = new KeystoneShardCore(shardId, host.sql, host.tx);
  core.initRoot(TableName.parse(name));

  const stub: ReturnType<KeystoneClientOptions["getShard"]> = {
    put: async (key, value, expected, _issuedAt, recordOutbox, expiresAtMs) => {
      const parsedExpected =
        expected === undefined
          ? undefined
          : expected === null
            ? null
            : EncodedValue.parse(expected);
      const res = core.put(OrderedTerm.parse(key), EncodedValue.parse(value), parsedExpected, {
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

  const client = new KeystoneClient({
    rootShardId: shardId,
    cache: new IsolateRouteCache(shardId),
    getShard: () => stub,
  });
  return { core, client, shardId };
}

describe("KEYSTONE Round 5 bughunt repros", () => {
  test("R5-BUG 1: ShardWatchHub indexes all resolvePrefixBounds() watchers in O(1)/O(depth) buckets (0 rawWatchers)", () => {
    class MockSocket {
      sent: string[] = [];
      attachment: unknown = null;
      send(data: string): void {
        this.sent.push(data);
      }
      close(): void {}
      serializeAttachment(v: unknown): void {
        this.attachment = v;
      }
      deserializeAttachment(): unknown {
        return this.attachment;
      }
    }

    const accepted: MockSocket[] = [];
    const ctx: WatchHubContext = {
      id: { toString: () => "shard-watch-0" } as DurableObjectId,
      acceptWebSocket: () => undefined,
      getWebSockets: () => accepted as unknown as WebSocket[],
      setWebSocketAutoResponse: () => undefined,
    };
    const hub = new ShardWatchHub(ctx);

    const exactSock = new MockSocket();
    const prefixSock = new MockSocket();
    const rootSock = new MockSocket();
    accepted.push(exactSock, prefixSock, rootSock);

    const exactBounds = resolvePrefixBounds(["user", "alice"]);
    hub.register(exactSock as unknown as WebSocket, {
      prefixHex: exactBounds.prefix.toHex(),
      endHex: exactBounds.endBound?.toHex() ?? null,
      lastVersion: 0,
    });

    const prefixBounds = resolvePrefixBounds(["user"]);
    hub.register(prefixSock as unknown as WebSocket, {
      prefixHex: prefixBounds.prefix.toHex(),
      endHex: prefixBounds.endBound?.toHex() ?? null,
      lastVersion: 0,
    });

    hub.register(rootSock as unknown as WebSocket, {
      prefixHex: "",
      endHex: null,
      lastVersion: 0,
    });

    // Previously ALL non-root watchers fell into rawWatchers because classifyTuplePrefixDepth
    // compared against nextBytePrefix() instead of prefixRange().end (prefix || 0xFF).
    expect(hub.activeCount()).toBe(3);
    expect(hub.rawWatcherCount()).toBe(0);

    hub.broadcastEvent({
      version: LamportVersion.parse(1),
      key: OrderedTerm.encode(["user", "alice", "settings"]),
      op: "put",
      value: EncodedValue.encode({ theme: "dark" }),
      expiresAtMs: null,
    });
    expect(exactSock.sent.length).toBe(1);
    expect(prefixSock.sent.length).toBe(1);
    expect(rootSock.sent.length).toBe(1);

    // Must NOT match ["user", "alice\0other"] (escaped NUL string prefix edge case!)
    hub.broadcastEvent({
      version: LamportVersion.parse(2),
      key: OrderedTerm.encode(["user", "alice\0other"]),
      op: "put",
      value: EncodedValue.encode({ other: true }),
      expiresAtMs: null,
    });
    expect(exactSock.sent.length).toBe(1);
    expect(prefixSock.sent.length).toBe(2);
    expect(rootSock.sent.length).toBe(2);

    // And readWatchLogSince() with resolvePrefixBounds(["user", "alice"]) must ALSO exclude
    // ["user", "alice\0other"] (previously nextBytePrefix leaked NUL-escaped strings on replay!).
    const wlHost = createSqliteHost();
    const wlCore = new KeystoneShardCore(ShardId.parse("wl-nul-0"), wlHost.sql, wlHost.tx);
    wlCore.initRoot(TableName.parse("wl-nul"));
    wlCore.put(OrderedTerm.encode(["user", "alice", "settings"]), EncodedValue.encode(1));
    wlCore.put(OrderedTerm.encode(["user", "alice\0other"]), EncodedValue.encode(2));
    const replay = wlCore.readWatchLogSince(
      LamportVersion.parse(0),
      exactBounds.prefix,
      exactBounds.endBound,
    );
    expect(replay.compacted).toBe(false);
    if (!replay.compacted) {
      expect(replay.events.map((e) => e.key.decode())).toEqual([["user", "alice", "settings"]]);
    }
  });

  test("R5-BUG 2: KeystoneIndexedTable preserves bigint, Uint8Array, and nested TupleKey across updates & stale replay", async () => {
    const primary = createSingleShardTable("rich-keys");
    const idxStore = createSingleShardTable("rich-keys-idx");
    primary.core.enableOutbox();

    const indexed = new KeystoneIndexedTable({
      name: "rich-keys",
      primary: primary.client,
      syncFastPath: false,
      openIndexTable: () => idxStore.client,
      listShards: async () => [primary.shardId],
      shardOutbox: () => ({
        readOutbox: async (limit) => primary.core.readOutbox(limit).map(toWireOutboxEntry),
        ackOutbox: async (seqs) => primary.core.ackOutbox(seqs),
      }),
      indexes: {
        byTag: {
          name: "byTag",
          project: (_pk, value) => {
            if (typeof value !== "object" || value === null || Array.isArray(value)) return [];
            const obj = value as JsonObject;
            const tag = obj["tag"];
            if (typeof tag !== "string") return [];
            return [{ key: [tag, 42n] }];
          },
        },
      },
    });
    await indexed.markIndexReady("byTag");

    const nestedPk: TupleKey = ["org", ["team", 7n], new Uint8Array([0xab, 0xcd])];
    const p1 = await indexed.put(nestedPk, { tag: "alpha", v: 1 });
    expect(p1.swapped).toBe(true);
    await indexed.drainOutbox();

    const q1 = await indexed.queryIndex("byTag", ["alpha"]);
    expect(q1.entries.length).toBe(1);
    expect(q1.entries[0]?.indexKey).toEqual(["alpha", 42n]);
    expect(q1.entries[0]?.primaryKey).toEqual(nestedPk);

    // Update tag alpha -> beta: fence must parse losslessly and delete the old alpha entry!
    const p2 = await indexed.put(nestedPk, { tag: "beta", v: 2 });
    expect(p2.swapped).toBe(true);
    await indexed.drainOutbox();

    const qAlphaAfter = await indexed.queryIndex("byTag", ["alpha"]);
    const qBetaAfter = await indexed.queryIndex("byTag", ["beta"]);
    expect(qAlphaAfter.entries).toEqual([]);
    expect(qBetaAfter.entries.length).toBe(1);
    expect(qBetaAfter.entries[0]?.primaryKey).toEqual(nestedPk);

    // Out-of-order replay of older version (p1.version) must be rejected by the version fence!
    const staleApplied = await indexed.applyProjectionEvent("byTag", nestedPk, p1.version!, "put", {
      tag: "alpha",
      v: 1,
    });
    expect(staleApplied).toBe(false);
    expect((await indexed.queryIndex("byTag", ["alpha"])).entries).toEqual([]);
  });

  test("R5-BUG 3: KeystoneReadCache clamps cache TTL to per-key expiresAtMs, preserves expiresAtMs, and frees generations", async () => {
    let nowMs = 10_000;
    let originGets = 0;
    const originState = new Map<string, { value: JsonValue; expiresAtMs?: number }>();
    originState.set("short", { value: { ok: 1 }, expiresAtMs: 10_500 });
    originState.set("expired", { value: { ok: 2 }, expiresAtMs: 9_999 });

    const table = {
      get: async (key: TupleKey): Promise<GetResult> => {
        originGets += 1;
        const row = originState.get(String(key[0]));
        if (row === undefined) return { found: false, value: undefined };
        if (row.expiresAtMs !== undefined && row.expiresAtMs <= nowMs) {
          return { found: false, value: undefined };
        }
        return {
          found: true,
          value: row.value,
          version: LamportVersion.parse(1),
          ...(row.expiresAtMs !== undefined ? { expiresAtMs: row.expiresAtMs } : {}),
        };
      },
      put: async (key: TupleKey, value: JsonValue) => {
        originState.set(String(key[0]), { value });
        return { swapped: true, value, previous: null };
      },
      rm: async (key: TupleKey) => {
        const existed = originState.delete(String(key[0]));
        return { deleted: existed, previous: null };
      },
      scan: async () => [],
    };

    const l1 = new MemoryReadCacheStore(128);
    const cache = new KeystoneReadCache(table, {
      ttlMs: 30_000, // 30s cache TTL >> 500ms key TTL!
      l1,
      now: () => nowMs,
    });

    // At t=10_000: miss -> caches for only 500ms (expires at 10_500), NOT 40_000!
    const r1 = await cache.get(["short"]);
    expect(r1).toEqual({
      found: true,
      value: { ok: 1 },
      version: LamportVersion.parse(1),
      expiresAtMs: 10_500,
    });
    expect(originGets).toBe(1);

    // At t=10_400: L1 hit preserves expiresAtMs!
    nowMs = 10_400;
    const r2 = await cache.get(["short"]);
    expect(r2).toEqual({
      found: true,
      value: { ok: 1 },
      version: LamportVersion.parse(1),
      expiresAtMs: 10_500,
    });
    expect(originGets).toBe(1);

    // At t=10_500: key TTL expired -> L1 MUST NOT serve stale value past key's expiresAtMs!
    nowMs = 10_500;
    const r3 = await cache.get(["short"]);
    expect(r3).toEqual({ found: false, value: undefined });
    expect(originGets).toBe(2);

    // Put 500 distinct keys and verify internal `generations` Map does not leak unboundedly!
    for (let i = 0; i < 500; i += 1) {
      await cache.put([`k-${i}`], i);
      await cache.invalidate([`k-${i}`]);
    }
    const internalGens = (cache as unknown as { generations: Map<string, number> }).generations;
    expect(internalGens.size).toBe(0);
  });

  test("R5-BUG 4 & R5-BUG 5: cold-wake ackOutbox() and beginSplit() hydrate version_clock before mutating", () => {
    // R5-BUG 4: cold-wake ackOutbox()
    const host1 = createSqliteHost();
    const shardId1 = ShardId.parse("cold-ack-0");
    const core1 = new KeystoneShardCore(shardId1, host1.sql, host1.tx);
    core1.initRoot(TableName.parse("t1"));
    core1.enableOutbox();
    // Write 10 keys (< META_FLUSH_INTERVAL=256 so keystone_meta.version_clock stays 0 in SQLite)
    for (let i = 0; i < 10; i += 1) {
      const r = core1.put(OrderedTerm.encode(["k", i]), EncodedValue.encode(i), undefined, {
        recordWatchLog: false,
      });
      expect(r.ok && r.swapped).toBe(true);
    }
    // Simulate DO eviction -> brand-new cold instance calls readOutbox + ackOutbox BEFORE any put/get!
    const coldAckCore = new KeystoneShardCore(shardId1, host1.sql, host1.tx);
    const pending = coldAckCore.readOutbox(100);
    expect(pending.length).toBe(10);
    expect(coldAckCore.ackOutbox(pending.map((e) => e.seq))).toBe(10);

    // Simulate another DO eviction -> versionClock MUST still be 10 (NOT regressed to 1)!
    const postEvictCore = new KeystoneShardCore(shardId1, host1.sql, host1.tx);
    expect(postEvictCore.versionClock()).toBe(LamportVersion.parse(10));

    // R5-BUG 5: cold-wake beginSplit()
    const host2 = createSqliteHost();
    const shardId2 = ShardId.parse("cold-split-0");
    const core2 = new KeystoneShardCore(shardId2, host2.sql, host2.tx);
    core2.initRoot(TableName.parse("t2"));
    core2.enableOutbox();
    for (let i = 0; i < 6; i += 1) {
      core2.put(OrderedTerm.encode(["k", i]), EncodedValue.encode(i), undefined, {
        recordWatchLog: false,
      });
    }
    // Simulate DO eviction -> brand-new cold instance runs beginSplit() directly!
    const coldSplitCore = new KeystoneShardCore(shardId2, host2.sql, host2.tx);
    const payload = coldSplitCore.beginSplit(ShardId.parse("cold-split-1"));
    expect(payload).not.toBeNull();
    expect(payload?.versionClock).toBe(LamportVersion.parse(6));
  });

  test("R5-BUG 6: readWatchLogSince() signals compacted when retained events exceed replay limit", () => {
    const host = createSqliteHost();
    const core = new KeystoneShardCore(ShardId.parse("wl-0"), host.sql, host.tx);
    core.initRoot(TableName.parse("wl"));
    for (let i = 0; i < 10; i += 1) {
      core.put(OrderedTerm.encode(["k", i]), EncodedValue.encode(i), undefined, {
        recordWatchLog: true,
        watchLogMaxRows: 100,
      });
    }
    // Asking with limit = 5 when 10 events match must signal compacted (not silently drop 6..10)!
    const truncated = core.readWatchLogSince(LamportVersion.parse(0), OrderedTerm.EMPTY, null, 5);
    expect(truncated.compacted).toBe(true);
    expect(truncated.currentVersion).toBe(LamportVersion.parse(10));

    // Asking with limit = 10 replays all 10 events cleanly.
    const exact = core.readWatchLogSince(LamportVersion.parse(0), OrderedTerm.EMPTY, null, 10);
    expect(exact.compacted).toBe(false);
    if (!exact.compacted) {
      expect(exact.events.length).toBe(10);
    }
  });

  test("R5-BUG 10: DurabilityShard exports durability_outbox memos and fences exportRightSlice/importRightSlice on clones", async () => {
    const leftHost = createSqliteHost();
    leftHost.db.exec(`
      CREATE TABLE durability_outbox (
        id TEXT PRIMARY KEY, channel TEXT NOT NULL, entry_key TEXT NOT NULL,
        version INTEGER NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL,
        attempt INTEGER NOT NULL, next_attempt_at INTEGER NOT NULL,
        last_error TEXT, last_error_name TEXT, created_at INTEGER NOT NULL,
        generation_id TEXT NOT NULL
      );
      CREATE TABLE durability_outbox_seq (id INTEGER PRIMARY KEY CHECK (id = 1), next_version INTEGER NOT NULL);
      INSERT INTO durability_outbox_seq (id, next_version) VALUES (1, 5);
      CREATE TABLE durability_memos (
        owner TEXT NOT NULL, key TEXT NOT NULL, generation_id TEXT NOT NULL,
        memo_key TEXT NOT NULL, result TEXT NOT NULL,
        PRIMARY KEY (owner, key, generation_id, memo_key)
      );
    `);
    leftHost.db.exec(`
      INSERT INTO durability_outbox VALUES ('ob-r', 'default', 'k-right', 4, '{}', 'pending', 0, 1000, NULL, NULL, 1000, 'gen-1');
      INSERT INTO durability_memos VALUES ('durability_outbox', 'ob-r', 'gen-1', 'step-1', '{"done":true}');
    `);

    const leftShard = new DurabilityShard<string>({
      selfId: "L",
      storage: { sql: leftHost.sql, transactionSync: (fn) => leftHost.tx.transactionSync(fn) },
      partition: {
        outbox: (entry, { splitPoint }) => (entry.entryKey >= splitPoint ? "right" : "left"),
      },
    });
    const slice = leftShard.exportRightSlice({ splitId: "sp-1", splitPoint: "k-m" });
    expect(slice.outbox.length).toBe(1);
    expect(slice.memos.length).toBe(1);
    expect(slice.memos[0]?.memoKey).toBe("step-1");

    // Unsettled clone fences exportRightSlice & importRightSlice
    const cloneHost = createSqliteHost();
    const ownerShard = new DurabilityShard<string>({
      selfId: "L",
      storage: { sql: cloneHost.sql, transactionSync: (fn) => cloneHost.tx.transactionSync(fn) },
    });
    ownerShard.beginSplit("sp-clone");

    const cloneShard = new DurabilityShard<string>({
      selfId: "R",
      storage: { sql: cloneHost.sql, transactionSync: (fn) => cloneHost.tx.transactionSync(fn) },
    });
    expect(cloneShard.isUnsettledClone()).toBe(true);
    expect(cloneShard.exportRightSlice({ splitId: "sp-clone", splitPoint: "m" }).calls).toEqual([]);
    const importRes = await cloneShard.importRightSlice({
      splitId: "sp-clone",
      splitPoint: "m",
      slice,
    });
    expect(importRes.settled).toBe(false);
  });

  test("R5-BUG 11: KeystoneIndexedTable.drainOutbox() validates bounds and Symbol.dispose disposes handles", async () => {
    let primaryDisposed = 0;
    let indexDisposed = 0;
    const makeDisposable = (onDispose: () => void): KeystoneIndexableTable =>
      ({
        put: async () => ({ swapped: true, value: null, previous: null }),
        get: async (): Promise<GetResult> => ({ found: false, value: undefined }),
        rm: async () => ({ deleted: false, previous: null }),
        scan: async () => ({ entries: [], cursor: null }),
        [Symbol.dispose]() {
          onDispose();
        },
      }) as unknown as KeystoneIndexableTable;

    const indexed = new KeystoneIndexedTable({
      name: "disp",
      primary: makeDisposable(() => {
        primaryDisposed += 1;
      }),
      openIndexTable: () =>
        makeDisposable(() => {
          indexDisposed += 1;
        }),
      listShards: async () => [],
      shardOutbox: () => ({
        readOutbox: async () => [],
        ackOutbox: async () => 0,
      }),
      indexes: {
        idxA: { name: "a", project: () => [] },
      },
    });

    let err: unknown = null;
    try {
      await indexed.drainOutbox(0);
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(RangeError);

    indexed[Symbol.dispose]();
    expect(primaryDisposed).toBe(1);
    expect(indexDisposed).toBe(1);
  });
});
