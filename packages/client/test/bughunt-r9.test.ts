import { describe, expect, test } from "bun:test";
import {
  Cursor,
  EncodedValue,
  LamportVersion,
  OrderedTerm,
  ScanCursor,
  ShardId,
  TableName,
  type JsonValue,
  type TupleKey,
  type WatchEvent,
  type WatchServerFrame,
} from "@keystonedb/shared";
import { KeystoneIndexedTable, type KeystoneIndexableTable } from "../src/indexed-table.js";
import { IsolateRouteCache } from "../src/route-cache.js";
import { KeystoneWatchStream, resolvePrefixBounds } from "../src/watch.js";
import type {
  GetResult,
  PutOptions,
  PutResult,
  RmOptions,
  RmResult,
  ScanOptions,
  ScanResult,
} from "../src/client.js";

class InMemoryIndexableTable implements KeystoneIndexableTable {
  readonly rows = new Map<
    string,
    { key: OrderedTerm; value: JsonValue; version: LamportVersion }
  >();
  private clock = 0;
  onBeforePut?: (key: TupleKey, value: JsonValue, options?: PutOptions) => Promise<void> | void;

  private toTerm(key: TupleKey | OrderedTerm): OrderedTerm {
    return key instanceof OrderedTerm ? key : OrderedTerm.encode(key);
  }

  async put(
    key: TupleKey | OrderedTerm,
    value: JsonValue,
    options?: PutOptions,
  ): Promise<PutResult> {
    const term = this.toTerm(key);
    const decoded = term.decode();
    if (this.onBeforePut !== undefined) {
      await this.onBeforePut(decoded, value, options);
    }
    const hex = term.toHex();
    const existing = this.rows.get(hex);
    if (options?.ifAbsent === true && existing !== undefined) {
      return {
        swapped: false,
        value: structuredClone(existing.value),
        previous: structuredClone(existing.value),
      };
    }
    if (options?.expected !== undefined) {
      if (existing === undefined) {
        return { swapped: false, value: undefined, previous: undefined };
      }
      const curBytes = EncodedValue.encode(existing.value);
      const expBytes = EncodedValue.encode(options.expected);
      if (!curBytes.equals(expBytes)) {
        return {
          swapped: false,
          value: structuredClone(existing.value),
          previous: structuredClone(existing.value),
        };
      }
    }
    this.clock += 1;
    const nextVersion = LamportVersion.parse(this.clock);
    const prev = existing !== undefined ? structuredClone(existing.value) : undefined;
    this.rows.set(hex, { key: term, value: structuredClone(value), version: nextVersion });
    return { swapped: true, value: structuredClone(value), previous: prev, version: nextVersion };
  }

  async get(key: TupleKey | OrderedTerm): Promise<GetResult> {
    const term = this.toTerm(key);
    const existing = this.rows.get(term.toHex());
    if (existing === undefined) {
      return { found: false, value: undefined };
    }
    return { found: true, value: structuredClone(existing.value), version: existing.version };
  }

  async rm(key: TupleKey | OrderedTerm, options?: RmOptions): Promise<RmResult> {
    const term = this.toTerm(key);
    const hex = term.toHex();
    const existing = this.rows.get(hex);
    if (existing === undefined) return { deleted: false, previous: undefined };
    if (options?.expected !== undefined) {
      const curBytes = EncodedValue.encode(existing.value);
      const expBytes = EncodedValue.encode(options.expected);
      if (!curBytes.equals(expBytes)) {
        return { deleted: false, previous: structuredClone(existing.value) };
      }
    }
    const prev = structuredClone(existing.value);
    this.rows.delete(hex);
    return { deleted: true, previous: prev };
  }

  async scan(target: TupleKey | ScanCursor, options?: ScanOptions): Promise<ScanResult> {
    const limit = options?.limit ?? 100;
    const isCursor = target instanceof ScanCursor;
    const startHex = isCursor ? target.start.toHex() : OrderedTerm.encode(target).toHex();
    const endHex = isCursor ? (target.end !== null ? target.end.toHex() : null) : null;
    const sorted = Array.from(this.rows.entries())
      .filter(([hex]) => hex >= startHex && (endHex === null || hex < endHex))
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const slice = sorted.slice(0, limit);
    const last = slice[slice.length - 1];
    const hasMore = sorted.length > limit;
    return {
      entries: slice.map(([, row]) => ({ key: row.key, value: structuredClone(row.value) })),
      cursor:
        hasMore && last !== undefined
          ? ScanCursor.create(Cursor.after(last[1].key), isCursor ? target.end : null, "asc")
          : null,
    };
  }
}

class FakeWatchSocket {
  private listeners = new Map<string, Set<(ev: unknown) => void>>();
  closed = false;
  onAccept?: () => void;

  accept(): void {
    this.onAccept?.();
  }

  addEventListener(type: string, fn: (ev: unknown) => void): void {
    let set = this.listeners.get(type);
    if (set === undefined) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(fn);
  }

  close(): void {
    this.closed = true;
    const set = this.listeners.get("close");
    if (set !== undefined) {
      for (const fn of set) fn({});
    }
  }

  emitFrame(frame: WatchServerFrame): void {
    const set = this.listeners.get("message");
    if (set === undefined) return;
    const data = JSON.stringify(frame);
    for (const fn of set) fn({ data });
  }
}

describe("Round 9 Bug Hunt: Crash-Safe Backfill & Watch Resync Sibling Discovery", () => {
  test("R9-5: backfillIndex persists META_KEY.pending so a crash between Step 2 and Step 4 after concurrent rm cleans up v:0 zombies on resume", async () => {
    const primary = new InMemoryIndexableTable();
    const indexTable = new InMemoryIndexableTable();

    await primary.put(["doc", "doc-01"], { tag: "alpha", score: 10 });
    await primary.put(["doc", "doc-02"], { tag: "gamma", score: 20 });

    const indexed = new KeystoneIndexedTable({
      name: TableName.parse("r9-backfill-zombie"),
      primary,
      openIndexTable: () => indexTable,
      indexes: {
        byTag: {
          name: "byTag",
          project: (_pk, value) => {
            const v = value as { tag: string; score: number };
            return [{ key: [v.tag, v.score], value }];
          },
        },
      },
      syncFastPath: false,
    });

    // Simulate the exact R9-5 interleaving caught by Norns:
    // 1. backfillIndex starts doc-02 (v=0), wins fence, then right before its Step 2 entry upsert,
    //    a concurrent live rm (v=5) deletes doc-02 from primary AND finishes its fence/delete.
    // 2. backfillIndex executes Step 2 (writes zombie ["entry", "gamma", 20, "doc", "doc-02"]@v0),
    //    then CRASHES before Step 4 (post-write fence re-check)!
    let injectedInterleaving = false;
    let crashAfterZombieWrite = false;
    indexTable.onBeforePut = async (key) => {
      if (
        !injectedInterleaving &&
        key[0] === "entry" &&
        key[1] === "gamma" &&
        key[2] === 20 &&
        key[3] === "doc" &&
        key[4] === "doc-02"
      ) {
        injectedInterleaving = true;
        // Concurrent live rm@v5 overtakes backfill@v0 and deletes doc-02 from primary!
        await primary.rm(["doc", "doc-02"]);
        await indexed.applyProjectionEvent(
          "byTag",
          ["doc", "doc-02"],
          LamportVersion.parse(5),
          "rm",
          null,
        );
        // Let this Step 2 upsert commit the v:0 zombie, then crash on the very next indexTable.get
        // (simulating crash between Step 2 and Step 4!).
        crashAfterZombieWrite = true;
      }
    };

    const origGet = indexTable.get.bind(indexTable);
    indexTable.get = async (key) => {
      if (crashAfterZombieWrite) {
        crashAfterZombieWrite = false;
        throw new Error("simulated crash between Step 2 and Step 4");
      }
      return origGet(key);
    };

    let firstBackfillFailed = false;
    try {
      await indexed.backfillIndex("byTag", { batchSize: 4 });
    } catch {
      firstBackfillFailed = true;
    }
    expect(firstBackfillFailed).toBe(true);

    // Confirm the v:0 zombie is actually present in indexTable right after the crash!
    const zombieBeforeResume = await indexTable.get(["entry", "gamma", 20, "doc", "doc-02"]);
    expect(zombieBeforeResume.found).toBe(true);

    // Resume backfillIndex (even though doc-02 is ALREADY GONE from primary!).
    // Because META_KEY.pending recorded doc-02 before apply, resume replays Mode C cleanup
    // and deletes the v:0 zombie before marking status = "ready"!
    const resumed = await indexed.backfillIndex("byTag", { batchSize: 4 });
    expect(resumed.status).toBe("ready");

    const queried = await indexed.queryIndex("byTag", [], { limit: 100 });
    expect(
      queried.entries.map((e) => ({ indexKey: e.indexKey, primaryKey: e.primaryKey })),
    ).toEqual([{ indexKey: ["alpha", 10], primaryKey: ["doc", "doc-01"] }]);
  });

  test("R9-3: KeystoneWatchStream learns rightSibling from resync_required frame and attaches to right shard", async () => {
    const leftId = ShardId.parse("r9-left-shard");
    const rightId = ShardId.parse("r9-right-shard");
    const splitHi = OrderedTerm.encode(["k", "m"]);
    const cache = new IsolateRouteCache(leftId);

    const sockets = new Map<string, FakeWatchSocket>();
    const opened: string[] = [];

    const bounds = resolvePrefixBounds(["k"]);
    const stream = await KeystoneWatchStream.open({
      prefix: bounds.prefix,
      endBound: bounds.endBound,
      cache,
      openShardWatch: async (shardId: ShardId) => {
        opened.push(shardId);
        const sock = new FakeWatchSocket();
        sockets.set(shardId, sock);
        sock.onAccept = () => {
          if (shardId === leftId) {
            // Left shard responds with resync_required carrying post-split hiHex + rightShardId!
            sock.emitFrame({
              type: "resync_required",
              shardId: leftId,
              currentVersion: LamportVersion.parse(10),
              reason: "compacted",
              hiHex: splitHi.toHex(),
              rightShardId: rightId,
            });
          } else if (shardId === rightId) {
            sock.emitFrame({
              type: "ready",
              shardId: rightId,
              loHex: splitHi.toHex(),
              hiHex: null,
              rightShardId: null,
              currentVersion: LamportVersion.parse(10),
            });
          }
        };
        return sock as unknown as WebSocket;
      },
    });

    // Right shard MUST have been discovered and attached from the resync_required frame!
    expect(opened).toContain(leftId);
    expect(opened).toContain(rightId);
    expect(cache.lookup(OrderedTerm.encode(["k", "z"])).shardId).toBe(rightId);

    // Subsequent events on rightId are delivered seamlessly!
    const rightSock = sockets.get(rightId);
    expect(rightSock).toBeDefined();
    rightSock?.emitFrame({
      type: "event",
      shardId: rightId,
      version: LamportVersion.parse(11),
      op: "put",
      keyHex: OrderedTerm.encode(["k", "z"]).toHex(),
      value: { live: true },
    });

    const received: WatchEvent[] = [];
    for await (const ev of stream) {
      received.push(ev);
      if (received.length === 2) break;
    }

    expect(received[0]?.type).toBe("resync_required");
    expect(received[1]?.type).toBe("put");
    if (received[1]?.type === "put") {
      expect(received[1].key).toEqual(["k", "z"]);
      expect(received[1].value).toEqual({ live: true });
    }
    stream.close();
  });
});
