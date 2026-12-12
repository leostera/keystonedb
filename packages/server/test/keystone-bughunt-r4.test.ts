import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  IsolateRouteCache,
  KeystoneClient,
  KeystoneIndexedTable,
  KeystoneWatchStream,
  type KeystoneIndexableTable,
  type KeystoneIndexDefinition,
} from "@keystonedb/client";
import {
  Cursor,
  EncodedValue,
  KeystoneKeyOutOfRangeError,
  LamportVersion,
  OrderedTerm,
  ShardId,
  TableName,
  toWireCountRangeResult,
  toWireOutboxEntry,
  type JsonValue,
  type KeystoneSqlStorage,
  type KeystoneTransactionHost,
  type SqlValue,
  type TupleKey,
  type WatchServerFrame,
} from "@keystonedb/shared";
import { DurabilityShard, KeystoneShardCore } from "../src/core.ts";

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

class FakeWatchSocket {
  private readonly listeners = new Map<string, Set<(ev: { data?: string }) => void>>();
  private readonly onAccept: (() => void) | undefined;
  closed = false;

  constructor(onAccept?: () => void) {
    this.onAccept = onAccept;
  }

  accept(): void {
    this.onAccept?.();
  }

  addEventListener(type: string, fn: (ev: { data?: string }) => void): void {
    let set = this.listeners.get(type);
    if (set === undefined) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(fn);
  }

  emit(type: string, data?: string): void {
    const ev = data !== undefined ? { data } : {};
    for (const fn of this.listeners.get(type) ?? []) {
      fn(ev);
    }
  }

  sendFrame(frame: WatchServerFrame): void {
    this.emit("message", JSON.stringify(frame));
  }

  close(): void {
    this.closed = true;
  }
}

describe("KEYSTONE Round 4 bughunt repros (index CAS, bounded drain, watch resync/close, count >64 shards, clone fence)", () => {
  test("R4-BUG 1: KeystoneIndexedTable throws on fence CAS contention exhaustion instead of silently ACKing outbox", async () => {
    const primaryHost = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const primaryCore = new KeystoneShardCore(shardId, primaryHost.sql, primaryHost.tx);
    primaryCore.initRoot(TableName.parse("docs"));
    primaryCore.enableOutbox();
    primaryCore.put(OrderedTerm.encode(["doc", 1]), EncodedValue.encode({ tag: "a" }));

    let ackedCount = 0;
    const alwaysContendedIndex: KeystoneIndexableTable = {
      get: async () => ({ found: false, value: undefined }),
      // Simulate perpetual CAS contention on the index table.
      put: async () => ({ swapped: false, value: undefined, previous: undefined }),
      rm: async () => ({ deleted: false, previous: undefined }),
      scan: async () => ({ entries: [], cursor: null }),
    };
    const byTag: KeystoneIndexDefinition = {
      name: "byTag",
      project: (_pk: TupleKey, value: JsonValue) => [{ key: ["t"], value }],
    };

    const indexed = new KeystoneIndexedTable({
      name: "docs",
      primary: alwaysContendedIndex,
      openIndexTable: () => alwaysContendedIndex,
      indexes: { byTag },
      syncFastPath: false,
      listShards: async () => [shardId],
      shardOutbox: () => ({
        readOutbox: async (limit) => primaryCore.readOutbox(limit).map(toWireOutboxEntry),
        ackOutbox: async (seqs) => {
          ackedCount += seqs.length;
          return seqs.length;
        },
      }),
    });

    let drainErr: unknown = null;
    try {
      await indexed.drainOutbox();
    } catch (err) {
      drainErr = err;
    }
    expect(drainErr).toBeInstanceOf(Error);
    expect(String(drainErr)).toContain("exhausted fence CAS retries");
    expect(ackedCount).toBe(0);
    expect(primaryCore.outboxCount()).toBe(1);
  });

  test("R4-BUG 2: KeystoneIndexedTable.drainOutbox(batchSize) accepts numeric arg and bounds total events per call", async () => {
    const primaryHost = createSqliteHost();
    const shardId = ShardId.parse("shard-0");
    const primaryCore = new KeystoneShardCore(shardId, primaryHost.sql, primaryHost.tx);
    primaryCore.initRoot(TableName.parse("items"));
    primaryCore.enableOutbox();
    for (let i = 0; i < 10; i += 1) {
      primaryCore.put(OrderedTerm.encode(["it", i]), EncodedValue.encode({ n: i }));
    }

    const indexStore = new Map<string, JsonValue>();
    const memTable: KeystoneIndexableTable = {
      get: async (k) => {
        const hex = OrderedTerm.from(k).toHex();
        const val = indexStore.get(hex);
        return val === undefined
          ? { found: false, value: undefined }
          : { found: true, value: val, version: LamportVersion.ZERO };
      },
      put: async (k, v) => {
        indexStore.set(OrderedTerm.from(k).toHex(), v);
        return { swapped: true, value: v, previous: undefined };
      },
      rm: async (k) => {
        const hex = OrderedTerm.from(k).toHex();
        const existed = indexStore.delete(hex);
        return { deleted: existed, previous: undefined };
      },
      scan: async () => ({ entries: [], cursor: null }),
    };

    const byN: KeystoneIndexDefinition = {
      name: "byN",
      project: (_pk, v) => [{ key: ["n"], value: v }],
    };

    const indexed = new KeystoneIndexedTable({
      name: "items",
      primary: memTable,
      openIndexTable: () => memTable,
      indexes: { byN },
      syncFastPath: false,
      listShards: async () => [shardId],
      shardOutbox: () => ({
        readOutbox: async (limit) => primaryCore.readOutbox(limit).map(toWireOutboxEntry),
        ackOutbox: async (seqs) => primaryCore.ackOutbox(seqs.map((s) => s as never)),
      }),
    });

    // Numeric argument (KeystoneOutboxDrainerDO contract) drains at most 3 events per turn!
    const firstTurn = await indexed.drainOutbox(3);
    expect(firstTurn.eventsProcessed).toBe(3);
    expect(firstTurn.eventsAcked).toBe(3);
    expect(primaryCore.outboxCount()).toBe(7);

    // Calling with no args drains all remaining events.
    const rest = await indexed.drainOutbox();
    expect(rest.eventsProcessed).toBe(7);
    expect(rest.eventsAcked).toBe(7);
    expect(primaryCore.outboxCount()).toBe(0);
  });

  test("R4-BUG 3 & R4-BUG 4: KeystoneWatchStream updates lastVersionByShard on resync_required and cancels pending handshakes on close()", async () => {
    const shardId = ShardId.parse("shard-0");
    const cache = new IsolateRouteCache(shardId);
    const seenAfterVersions: Array<LamportVersion | undefined> = [];
    const sockets: FakeWatchSocket[] = [];

    const stream = await KeystoneWatchStream.open({
      prefix: OrderedTerm.EMPTY,
      endBound: null,
      cache,
      openShardWatch: async (_sid, query) => {
        seenAfterVersions.push(query.afterVersion);
        const idx = sockets.length;
        const sock = new FakeWatchSocket(() => {
          queueMicrotask(() => {
            if (idx === 0) {
              sock.sendFrame({
                type: "ready",
                shardId,
                loHex: "",
                hiHex: null,
                rightShardId: null,
                currentVersion: 5,
              });
            } else if (idx === 1) {
              sock.sendFrame({
                type: "resync_required",
                shardId,
                currentVersion: 500,
                reason: "compacted",
              });
            } else {
              sock.sendFrame({
                type: "ready",
                shardId,
                loHex: "",
                hiHex: null,
                rightShardId: null,
                currentVersion: 500,
              });
            }
          });
        });
        sockets.push(sock);
        return sock as unknown as WebSocket;
      },
    });

    // Drop socket 1 -> reconnects with afterVersion = 5 -> server sends resync_required(500).
    sockets[0]?.emit("close");
    const resyncEv = await stream.next();
    expect(resyncEv.done).toBe(false);
    if (!resyncEv.done) {
      expect(resyncEv.value).toMatchObject({
        type: "resync_required",
        currentVersion: LamportVersion.parse(500),
      });
    }

    // Drop socket 2 -> MUST reconnect with afterVersion = 500 (NOT stale 5!).
    sockets[1]?.emit("close");
    await new Promise((r) => setTimeout(r, 15));
    expect(seenAfterVersions).toEqual([
      undefined,
      LamportVersion.parse(5),
      LamportVersion.parse(500),
    ]);
    stream.close();

    // R4-BUG 3: closing while a handshake never sends "ready" resolves immediately without waiting 5s.
    const ac = new AbortController();
    const hangingSock = new FakeWatchSocket(() => {
      // Abort AFTER accept() when readyTimer is actively armed.
      queueMicrotask(() => ac.abort());
    });
    const t0 = Date.now();
    const openPromise = KeystoneWatchStream.open({
      prefix: OrderedTerm.EMPTY,
      endBound: null,
      cache: new IsolateRouteCache(shardId),
      signal: ac.signal,
      openShardWatch: async () => hangingSock as unknown as WebSocket,
    });
    const abortedStream = await openPromise;
    expect(Date.now() - t0).toBeLessThan(500);
    expect(hangingSock.closed).toBe(true);
    abortedStream.close();
  });

  test("R4-BUG 7: KeystoneWatchStream.open() closes attached WebSockets if initialEntries() throws", async () => {
    const shardId = ShardId.parse("shard-0");
    const sock = new FakeWatchSocket(() => {
      queueMicrotask(() => {
        sock.sendFrame({
          type: "ready",
          shardId,
          loHex: "",
          hiHex: null,
          rightShardId: null,
          currentVersion: 1,
        });
      });
    });
    let openErr: unknown = null;
    try {
      await KeystoneWatchStream.open({
        prefix: OrderedTerm.EMPTY,
        endBound: null,
        cache: new IsolateRouteCache(shardId),
        openShardWatch: async () => sock as unknown as WebSocket,
        initialEntries: async () => {
          throw new Error("initial scan failed");
        },
      });
    } catch (err) {
      openErr = err;
    }
    expect(openErr).toBeInstanceOf(Error);
    expect(String(openErr)).toContain("initial scan failed");
    expect(sock.closed).toBe(true);
  });

  test("R4-BUG 5 & R4-BUG 6: countRange() rejects cursor < lo and KeystoneClient.count() succeeds across 80 shards (> maxHops=64)", async () => {
    const rightHost = createSqliteHost();
    const rightCore = new KeystoneShardCore(
      ShardId.parse("shard-right"),
      rightHost.sql,
      rightHost.tx,
    );
    rightCore.applySplitCopy({
      lo: OrderedTerm.encode(["m"]),
      hi: null,
      rightShardId: null,
      entries: [{ key: OrderedTerm.encode(["z"]), value: EncodedValue.encode(1) }],
    });

    // R4-BUG 5: cursor < shard.lo throws KeystoneKeyOutOfRangeError.
    expect(() => rightCore.countRange(Cursor.at(OrderedTerm.encode(["a"])), null)).toThrow(
      KeystoneKeyOutOfRangeError,
    );

    // R4-BUG 6: 80 chained shards (> default maxHops=64) must succeed cleanly on count([]).
    const totalShards = 80;
    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      maxHops: 16,
      getShard: (sid) => {
        const idx = Number(sid.replace("shard-", ""));
        const nextIdx = idx + 1;
        const hi = nextIdx < totalShards ? OrderedTerm.encode([nextIdx]) : null;
        return {
          put: async () => {
            throw new Error("unused");
          },
          get: async () => {
            throw new Error("unused");
          },
          rm: async () => {
            throw new Error("unused");
          },
          scanPage: async () => {
            throw new Error("unused");
          },
          countRange: async () =>
            toWireCountRangeResult({
              ok: true,
              count: 2,
              nextCursor: hi !== null ? hi.toCursor() : null,
              nextShardId: hi !== null ? ShardId.parse(`shard-${nextIdx}`) : null,
              shardHi: hi,
            }),
        };
      },
    });

    const counted = await client.count([]);
    expect(counted.count).toBe(totalShards * 2);
  });

  test("R4-BUG 9: DurabilityShard fences commitLeft / beginSplit / abortSplit on unsettled snapshot clones", async () => {
    const host = createSqliteHost();
    const leftShard = new DurabilityShard<OrderedTerm>({
      selfId: "do-left",
      storage: { sql: host.sql, transactionSync: (fn) => host.tx.transactionSync(fn) },
    });
    leftShard.beginSplit("split-1");

    // Simulate verbatim snapshot clone booting on do-right BEFORE settleRight().
    const unsettledRight = new DurabilityShard<OrderedTerm>({
      selfId: "do-right",
      storage: { sql: host.sql, transactionSync: (fn) => host.tx.transactionSync(fn) },
    });
    expect(unsettledRight.isUnsettledClone()).toBe(true);

    // commitLeft(), beginSplit(), and abortSplit() must all be no-ops / refused on unsettled clone!
    const commitRes = await unsettledRight.commitLeft({
      splitId: "split-1",
      splitPoint: OrderedTerm.encode(["m"]),
    });
    expect(commitRes).toEqual({ committed: false, nextAlarmAt: null });

    unsettledRight.beginSplit("split-rogue");
    unsettledRight.abortSplit("split-1");
    expect(unsettledRight.isUnsettledClone()).toBe(true);
    expect(unsettledRight.meta()).toMatchObject({
      ownerDoId: "do-left",
      status: "splitting",
      splitId: "split-1",
    });
  });
});
