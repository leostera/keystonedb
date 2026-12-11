import { describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { KeystoneShardCore } from "@keystonedb/server/core";
import { EncodedValue, OrderedTerm, ShardId, TableName } from "@keystonedb/shared";
import { createNodeSqliteHost } from "./sqlite-host.ts";

describe("spec/keystone-ttl.spock runtime trace conformance", () => {
  test("KeystoneShardCore TTL lease CAS, reap, and split alarm handoff conform to spec/keystone-ttl.spock", async () => {
    const s0Host = createNodeSqliteHost();
    const s1Host = createNodeSqliteHost();
    const s0 = new KeystoneShardCore(ShardId.parse("shard-0"), s0Host.sql, s0Host.tx);
    const s1 = new KeystoneShardCore(ShardId.parse("shard-1"), s1Host.sql, s1Host.tx);
    s0.initRoot(TableName.parse("ttl-trace"));
    s0.enableOutbox();

    const k0 = OrderedTerm.encode([0]);
    const k1 = OrderedTerm.encode([1]);
    const v0 = EncodedValue.encode(0);

    const trace = createTrace({
      next_shard: 1,
      _cas_violation: false,
    });

    // 1. t=0: put_ttl(shard=0, key=0, val=0, ttl=1) -> expires at t=1
    const put0 = s0.put(k0, v0, undefined, { nowMs: 0, expiresAtMs: 1 });
    expect(put0.ok && put0.swapped).toBe(true);
    expect(s0.nextTtlDeadlineMs()).toBe(1);
    trace.step("put_ttl", [0, 0, 0, 1], {});

    // 2. t=0: put_ttl(shard=0, key=1, val=0, ttl=1) -> expires at t=1
    const put1 = s0.put(k1, v0, undefined, { nowMs: 0, expiresAtMs: 1 });
    expect(put1.ok && put1.swapped).toBe(true);
    trace.step("put_ttl", [0, 1, 0, 1], {});

    // 3. t=1: tick(shard=0) -> both keys are logically expired!
    expect(s0.get(k0, 1)).toEqual({ ok: true, found: false });
    trace.step("tick", [0], {});

    // 4. t=1: expected CAS renew on expired k0 MUST be rejected
    const badRenew = s0.put(k0, v0, v0, { nowMs: 1, expiresAtMs: 2 });
    expect(badRenew).toEqual({ ok: true, swapped: false, value: null, previous: null });
    trace.step("put_expected_ttl", [0, 0, 0, 0, 1], {});

    // 5. t=1: ifAbsent CAS lease acquire on expired k0 MUST succeed with ttl=1 (expires at t=2)
    const reacquire = s0.put(k0, v0, null, { nowMs: 1, expiresAtMs: 2 });
    expect(reacquire.ok && reacquire.swapped).toBe(true);
    trace.step("put_if_absent_ttl", [0, 0, 0, 1], {});

    // 6. Split shard 0 at mid = [1] -> shard 1 carries k1 (expires at t=1)
    const payload = s0.beginSplit(ShardId.parse("shard-1"), k1);
    expect(payload).not.toBeNull();
    trace.step("begin_split", [0, 1, 1], {});

    const applied = s1.applySplitCopy(payload!, "ttl-trace");
    expect(applied).toMatchObject({ applied: true, matches: true });
    expect(s1.nextTtlDeadlineMs()).toBe(1);
    const notice = s0.commitSplit(ShardId.parse("shard-1"));
    expect(notice).not.toBeNull();
    expect(s0.nextTtlDeadlineMs()).toBe(2);
    trace.step("commit_split", [0, 1], {});

    // 7. Reap expired k1 on shard 1 at t=1
    const reaped = s1.reapExpired(1, 10);
    expect(reaped.reaped.length).toBe(1);
    expect(reaped.nextDeadlineMs).toBeNull();
    trace.step("reap_key", [1, 1], {});

    await expect(trace).toConformTo("spec/keystone-ttl.spock", {
      model: "small",
      requireActions: [
        "put_ttl",
        "tick",
        "put_expected_ttl",
        "put_if_absent_ttl",
        "begin_split",
        "commit_split",
        "reap_key",
      ],
    });
  });
});
