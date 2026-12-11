import { describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { KeystoneShardCore } from "@keystonedb/server/core";
import { EncodedValue, LamportVersion, OrderedTerm, ShardId, TableName } from "@keystonedb/shared";
import { createNodeSqliteHost } from "./sqlite-host.ts";

describe("spec/keystone-watch.spock runtime trace conformance", () => {
  test("KeystoneShardCore watch log + FIFO split handoff conform to spec/keystone-watch.spock", async () => {
    const s0Host = createNodeSqliteHost();
    const s1Host = createNodeSqliteHost();
    const s0 = new KeystoneShardCore(ShardId.parse("shard-0"), s0Host.sql, s0Host.tx);
    const s1 = new KeystoneShardCore(ShardId.parse("shard-1"), s1Host.sql, s1Host.tx);
    s0.initRoot(TableName.parse("watch-trace"));

    const k0 = OrderedTerm.encode([0]);
    const k1 = OrderedTerm.encode([1]);

    const trace = createTrace({
      next_shard: 1,
      sub_ready: false,
      resync_required: false,
      _monotonic_violation: false,
    });

    // 0. Open subscription and await full ready handshake on shard 0
    trace.step("open_subscribe", [], {});

    // 1. Mutate k1 on shard 0 -> version 1
    s0.put(k1, EncodedValue.encode("v1"), undefined, { nowMs: 100, watchLogMaxRows: 2 });
    expect(s0.versionClock()).toBe(LamportVersion.parse(1));
    trace.step("mutate", [0, 1], {});

    // 2. Begin + commit split at mid = [1] -> shard 1 inherits version_clock = 1
    const payload = s0.beginSplit(ShardId.parse("shard-1"), k1);
    expect(payload).not.toBeNull();
    trace.step("begin_split", [0, 1, 1], {});

    expect(s1.applySplitCopy(payload!, "watch-trace")).toMatchObject({
      applied: true,
      matches: true,
    });
    const notice = s0.commitSplit(ShardId.parse("shard-1"));
    expect(notice?.splitVersion).toBe(LamportVersion.parse(1));
    trace.step("commit_split", [0], {});

    // 3. Mutate k1 on NEW right shard 1 BEFORE subscriber attaches -> version 2
    s1.put(k1, EncodedValue.encode("v2"), undefined, { nowMs: 101, watchLogMaxRows: 2 });
    expect(s1.versionClock()).toBe(LamportVersion.parse(2));
    trace.step("mutate", [1, 1], {});

    // 4. Subscriber drains shard 0's FIFO stream through version 1 FIRST (before split notice!)
    const s0Replay = s0.readWatchLogSince(LamportVersion.ZERO, OrderedTerm.EMPTY, null);
    expect(s0Replay.compacted).toBe(false);
    if (!s0Replay.compacted) {
      expect(s0Replay.events.map((e) => e.version)).toEqual([LamportVersion.parse(1)]);
    }
    trace.step("deliver_next", [0, 1, 1], {});

    // 5. FIFO split notice arrives on shard 0 -> subscriber attaches to shard 1 at afterVersion = 1
    trace.step("receive_split_notice", [0, 1, 1], {});
    const s1Replay = s1.readWatchLogSince(LamportVersion.parse(1), OrderedTerm.EMPTY, null);
    expect(s1Replay.compacted).toBe(false);
    if (!s1Replay.compacted) {
      expect(s1Replay.events.map((e) => e.version)).toEqual([LamportVersion.parse(2)]);
    }
    trace.step("attach_right_after_split", [1], {});

    // 6. Deliver version 2 from shard 1 in strictly monotonic order (1 -> 2)
    trace.step("deliver_next", [1, 1, 2], {});

    // 7. Mutate k0 on left shard 0 -> version 2, delivered cleanly on shard 0
    s0.put(k0, EncodedValue.encode("left"), undefined, { nowMs: 102, watchLogMaxRows: 2 });
    trace.step("mutate", [0, 0], {});
    trace.step("deliver_next", [0, 0, 2], {});

    await expect(trace).toConformTo("spec/keystone-watch.spock", {
      model: "small",
      requireActions: [
        "open_subscribe",
        "mutate",
        "begin_split",
        "commit_split",
        "deliver_next",
        "receive_split_notice",
        "attach_right_after_split",
      ],
    });
  });
});
