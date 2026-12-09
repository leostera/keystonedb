import { afterEach, describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { KeystoneIndexedTable, KeystoneClient, IsolateRouteCache } from "@keystonedb/client";
import { KeystoneRouterCore, KeystoneShardCore } from "@keystonedb/server/core";
import {
  Cursor,
  EncodedValue,
  OrderedTerm,
  ShardId,
  TableName,
  type OutboxSeq,
  KEYSTONE_TRACE,
  toWireGetResult,
  toWireOutboxEntry,
  toWirePutResult,
  toWireRmResult,
  toWireRouteEntry,
  toWireScanPageResult,
} from "@keystonedb/shared";
import { createNodeSqliteHost } from "./sqlite-host.ts";

afterEach(() => {
  KEYSTONE_TRACE.setListener(null);
});

describe("spec/keystone-index.spock runtime trace conformance", () => {
  test("KeystoneShardCore outbox + KeystoneIndexedTable conform to spec/keystone-index.spock across put, split, outbox_emit, index_apply, rm, and backfill", async () => {
    const primaryShards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 2; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot(TableName.parse("idx-trace"));
      primaryShards.set(i, core);
    }

    const routerHost = createNodeSqliteHost();
    const router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);

    const makeClient = (shards: Map<number, KeystoneShardCore>, rtr: KeystoneRouterCore) =>
      new KeystoneClient({
        rootShardId: ShardId.parse("shard-0"),
        cache: new IsolateRouteCache(ShardId.parse("shard-0")),
        router: {
          snapshot: async () => rtr.snapshot().map(toWireRouteEntry),
        },
        getShard: (shardId) => {
          const idx = Number(shardId.replace("shard-", ""));
          const core = shards.get(idx);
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
          };
        },
      });

    const idxHost = createNodeSqliteHost();
    const idxShard = new KeystoneShardCore(ShardId.parse("shard-0"), idxHost.sql, idxHost.tx);
    idxShard.initRoot(TableName.parse("idx-table"));
    const idxRouterHost = createNodeSqliteHost();
    const idxRouter = new KeystoneRouterCore(
      ShardId.parse("shard-0"),
      idxRouterHost.sql,
      idxRouterHost.tx,
    );
    const idxMap = new Map<number, KeystoneShardCore>([[0, idxShard]]);

    const indexed = new KeystoneIndexedTable({
      name: "idx-trace",
      primary: makeClient(primaryShards, router),
      openIndexTable: () => makeClient(idxMap, idxRouter),
      syncFastPath: false,
      listShards: async () => [
        ShardId.parse("shard-0"),
        ...(primaryShards.get(1)?.meta().status === "active" ? [ShardId.parse("shard-1")] : []),
      ],
      shardOutbox: (shardId) => {
        const idx = Number(shardId.replace("shard-", ""));
        const core = primaryShards.get(idx)!;
        return {
          readOutbox: async (limit?: number) => core.readOutbox(limit).map(toWireOutboxEntry),
          ackOutbox: async (seqs: readonly OutboxSeq[]) => core.ackOutbox(seqs),
        };
      },
      indexes: {
        byVal: {
          name: "byVal",
          project: (_pk, value) => [{ key: [Number(value)], value }],
        },
      },
    });

    const trace = createTrace({
      _published: [0],
      _oracle: [],
    });

    // 1. Put key [0] = 0 and key [1] = 0 on shard 0 with outbox enabled
    await indexed.put([0], 0);
    trace.step("put", [0, 0, 0], {});
    await indexed.put([1], 0);
    trace.step("put", [0, 1, 0], {});

    // 2. Split shard 0 at mid = [1] -> shard 1 (partitions outbox!)
    const payload = primaryShards
      .get(0)!
      .beginSplit(ShardId.parse("shard-1"), OrderedTerm.encode([1]))!;
    primaryShards.get(1)!.applySplitCopy(payload, "idx-trace");
    const notice = primaryShards.get(0)!.commitSplit(ShardId.parse("shard-1"))!;
    router.applyNotice(notice);
    trace.step("split", [0, 1, 1, payload.outbox?.length ?? 0], {});

    // 3. Emit and apply outbox events from shard 0 and shard 1
    const s0Events = primaryShards.get(0)!.readOutbox(10);
    const s1Events = primaryShards.get(1)!.readOutbox(10);
    expect(s0Events.length).toBe(1);
    expect(s1Events.length).toBe(1);

    trace.step("outbox_emit", [0], {});
    trace.step("outbox_emit", [1], {});

    await indexed.drainOutbox();
    trace.step("index_apply", [], {});
    trace.step("index_apply", [], {});

    // 4. Online backfill finishes Building -> Ready
    const bf = await indexed.backfillIndex("byVal");
    expect(bf.status).toBe("ready");
    trace.step("backfill_step", [], {});
    trace.step("backfill_step", [], {});

    // 5. Verify final index matches exact primary keys [0] and [1]
    const queried = await indexed.queryIndex("byVal", []);
    expect(queried.entries.map((e) => e.primaryKey)).toEqual([[0], [1]]);

    await expect(trace).toConformTo("spec/keystone-index.spock", {
      model: "small",
      requireActions: ["put", "split", "outbox_emit", "index_apply", "backfill_step"],
    });
  });
});
