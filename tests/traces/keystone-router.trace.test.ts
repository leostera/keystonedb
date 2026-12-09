import { afterEach, describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { IsolateRouteCache } from "@keystonedb/client";
import { KeystoneRouterCore, KeystoneShardCore } from "@keystonedb/server/core";
import { KEYSTONE_TRACE, OrderedTerm, ShardId } from "@keystonedb/shared";
import { createNodeSqliteHost } from "./sqlite-host.ts";

afterEach(() => {
  KEYSTONE_TRACE.setListener(null);
});

function keyToInt(key: unknown): number {
  if (!(key instanceof Uint8Array)) throw new Error("expected Uint8Array key");
  const tuple = OrderedTerm.parse(key).decode();
  const n = tuple[0];
  if (typeof n !== "number") throw new Error("expected numeric key");
  return n;
}

function shardNum(shardId: unknown): number {
  if (typeof shardId !== "string") throw new Error("expected shardId string");
  return Number(shardId.replace("shard-", ""));
}

describe("spec/keystone-router.spock runtime trace conformance", () => {
  test("KeystoneRouterCore + IsolateRouteCache conform to spec/keystone-router.spock under out-of-order notices and eviction", async () => {
    const shards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 4; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot();
      shards.set(i, core);
    }

    const routerHost = createNodeSqliteHost();
    const router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);
    const isolate = new IsolateRouteCache(ShardId.parse("shard-0"));

    const trace = createTrace({
      _published: [0],
      router: [[0, 0]],
      isolate: [[0, 0]],
    });

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec === "keystone-shard" && ev.action === "split_commit") {
        const s = shardNum(ev.detail["shardId"]);
        const r = shardNum(ev.detail["rightShardId"]);
        const mid = keyToInt(ev.detail["mid"]);
        trace.step("leaf_split", [s, r, mid], {});
      } else if (ev.spec === "keystone-router" && ev.action === "router_apply") {
        trace.step("router_apply", [], {});
      } else if (ev.spec === "keystone-router" && ev.action === "isolate_learn") {
        trace.step("isolate_learn", [], {});
      } else if (ev.spec === "keystone-router" && ev.action === "isolate_evict") {
        trace.step("isolate_evict", [], { isolate: [[0, 0]] });
      }
    });

    // Split 1: shard 0 [0, 4) splits at mid=2 -> shard 1 [2, 4)
    const p1 = shards.get(0)!.beginSplit(ShardId.parse("shard-1"), OrderedTerm.encode([2]))!;
    shards.get(1)!.applySplitCopy(p1);
    const notice1 = shards.get(0)!.commitSplit()!;

    // Split 2: shard 0 [0, 2) splits at mid=1 -> shard 2 [1, 2)
    const p2 = shards.get(0)!.beginSplit(ShardId.parse("shard-2"), OrderedTerm.encode([1]))!;
    shards.get(2)!.applySplitCopy(p2);
    const notice2 = shards.get(0)!.commitSplit()!;

    // Deliver notices OUT OF ORDER to Router (notice2 first, then notice1, then duplicate!)
    expect(router.applyNotice(notice2)).toBe(true);
    expect(router.applyNotice(notice1)).toBe(true);
    expect(router.applyNotice(notice2)).toBe(false);

    // Isolate learns out of order, gets evicted, then warms from Router snapshot
    expect(isolate.learn(notice2.splitKey, notice2.rightShardId)).toBe(true);
    isolate.evict();
    isolate.mergeSnapshot(router.snapshot());

    expect(router.lookup(OrderedTerm.encode([3])).shardId).toBe("shard-1");
    expect(isolate.lookup(OrderedTerm.encode([1])).shardId).toBe("shard-2");

    await expect(trace).toConformTo("spec/keystone-router.spock", {
      model: "small",
      requireActions: ["leaf_split", "router_apply", "isolate_learn", "isolate_evict"],
    });
  });

  test("KeystoneRouterCore shard stats stay monotonic under out-of-order reports and splits", async () => {
    const shards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 2; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot();
      shards.set(i, core);
    }

    const routerHost = createNodeSqliteHost();
    const router = new KeystoneRouterCore(ShardId.parse("shard-0"), routerHost.sql, routerHost.tx);

    const trace = createTrace({
      _published: [0],
      router: [[0, 0]],
      isolate: [[0, 0]],
    });

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec === "keystone-shard" && ev.action === "split_commit") {
        const s = shardNum(ev.detail["shardId"]);
        const r = shardNum(ev.detail["rightShardId"]);
        const mid = keyToInt(ev.detail["mid"]);
        trace.step("leaf_split", [s, r, mid], {});
      } else if (ev.spec === "keystone-router" && ev.action === "router_apply") {
        trace.step("router_apply", [], {});
      } else if (ev.spec === "keystone-router" && ev.action === "router_apply_stats") {
        trace.step("router_apply_stats", [], {});
      }
    });

    // Heartbeat report at epoch 0, seq 1 on root shard 0 before split
    const preSplitReport = shards.get(0)!.nextStatsReport(128, 10, 1_000);
    trace.step("leaf_report_stats", [0], {});

    // Split shard 0 [0, 2) at mid=1 -> shard 1 [1, 2)
    const p1 = shards.get(0)!.beginSplit(ShardId.parse("shard-1"), OrderedTerm.encode([1]))!;
    shards.get(1)!.applySplitCopy(p1);
    const notice1 = shards.get(0)!.commitSplit()!;
    const postSplitLeft = shards.get(0)!.nextStatsReport(64, 5, 2_000);
    trace.step("leaf_report_stats", [0], {});
    const postSplitRight = shards.get(1)!.nextStatsReport(64, 5, 2_000);
    trace.step("leaf_report_stats", [1], {});

    // Deliver newer post-split stats first, then stale pre-split report (must be ignored!)
    expect(router.applyNotice(notice1)).toBe(true);
    expect(router.reportStats(postSplitLeft)).toBe(true);
    expect(router.reportStats(postSplitRight)).toBe(true);
    expect(router.reportStats(preSplitReport)).toBe(false);

    const summary = router.stats();
    expect(summary.routeCount).toBe(2);
    expect(summary.totalLiveBytes).toBe(128);
    expect(summary.shards[0]?.epoch).toBe(1);
    expect(summary.shards[0]?.seq).toBe(1);

    await expect(trace).toConformTo("spec/keystone-router.spock", {
      model: "small_stats",
      requireActions: ["leaf_split", "leaf_report_stats", "router_apply", "router_apply_stats"],
    });
  });
});
