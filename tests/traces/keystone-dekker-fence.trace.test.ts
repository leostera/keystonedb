// Runtime trace conformance test proving the Dekker namespace-deletion
// fence protocol executes cleanly on real KeystoneClient + SQLite KeystoneShardCore across
// live shard splits (namespace key and repo keys on different shards!) and conforms
// to `spec/keystone-dekker-fence.spock`.
import {
  KeystoneClient,
  IsolateRouteCache,
  type KeystoneShardClientStub,
} from "@keystonedb/client";
import { KeystoneShardCore } from "@keystonedb/server/core";
import {
  Cursor,
  EncodedValue,
  OrderedTerm,
  ShardId,
  TableName,
  toWireCountRangeResult,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  type JsonValue,
} from "@keystonedb/shared";
import { describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { createNodeSqliteHost } from "./sqlite-host.ts";

interface NsRecord {
  readonly status: "active" | "deleting";
  readonly gen: number;
}

interface RepoRecord {
  readonly status: "creating" | "ready";
  readonly gen: number;
  readonly writer?: number;
}

function asNsRecord(value: JsonValue | undefined): NsRecord | null {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return null;
  const entries = new Map<string, JsonValue>(Object.entries(value));
  const status = entries.get("status");
  const gen = entries.get("gen");
  if ((status === "active" || status === "deleting") && typeof gen === "number") {
    return { status, gen };
  }
  return null;
}

describe("spec/keystone-dekker-fence.spock runtime trace conformance", () => {
  test("Dekker namespace deletion fence on real KeystoneClient + split SQLite KeystoneShardCore conforms to Spock", async () => {
    const shards = new Map<string, KeystoneShardCore>();
    for (const id of ["shard-0", "shard-1"]) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(id), host.sql, host.tx);
      if (id === "shard-0") core.initRoot(TableName.parse("acct-dekker"));
      shards.set(id, core);
    }

    const cache = new IsolateRouteCache(ShardId.parse("shard-0"));
    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache,
      onRetryDelay: async () => {},
      getShard: (shardId): KeystoneShardClientStub => {
        const core = shards.get(shardId);
        if (core === undefined) throw new Error(`Unknown shard ${shardId}`);
        return {
          put: async (key, value, expected) =>
            toWirePutResult(
              core.put(
                OrderedTerm.parse(key),
                EncodedValue.parse(value),
                expected === undefined
                  ? undefined
                  : expected === null
                    ? null
                    : EncodedValue.parse(expected),
              ),
            ),
          get: async (key) => toWireGetResult(core.get(OrderedTerm.parse(key))),
          rm: async (key, expected) =>
            toWireRmResult(
              core.rm(
                OrderedTerm.parse(key),
                expected !== undefined ? EncodedValue.parse(expected) : undefined,
              ),
            ),
          scanPage: async (cursor, endBound, limit, _issuedAt, traceScanId, direction) =>
            toWireScanPageResult(
              core.scanPage(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                limit,
                direction ?? "asc",
                traceScanId,
              ),
            ),
          countRange: async (cursor, endBound, _issuedAt, traceCountId) =>
            toWireCountRangeResult(
              core.countRange(
                Cursor.fromBytes(cursor),
                endBound !== null ? Cursor.fromBytes(endBound) : null,
                traceCountId,
              ),
            ),
        };
      },
    });

    const nsKey = ["ns", "org"];
    const repo0Key = ["repo", "org", "r0"];
    const repoPrefix = ["repo", "org"];

    // Initialize namespace in Active(gen=0) on shard-0.
    const initNs: NsRecord = { status: "active", gen: 0 };
    expect(
      await client.put(nsKey, { status: initNs.status, gen: initNs.gen }, { ifAbsent: true }),
    ).toMatchObject({ swapped: true });

    // Split shard-0 at ["repo", "org", "r0"] so ["ns", "org"] lives on shard-0
    // and ["repo", "org", *] lives on shard-1 (true cross-shard Dekker mutual exclusion!).
    const splitMid = OrderedTerm.encode(repo0Key);
    const copyPayload = shards.get("shard-0")!.beginSplit(ShardId.parse("shard-1"), splitMid);
    expect(copyPayload).not.toBeNull();
    expect(shards.get("shard-1")!.applySplitCopy(copyPayload!).applied).toBe(true);
    expect(shards.get("shard-0")!.commitSplit()).not.toBeNull();

    const trace = createTrace({});

    // --- Race 1: Writer 0 reserves Creating(gen=0) on shard-1; Deleter 0 fences Deleting(gen=0) on shard-0;
    //     Writer 0 re-checks fence (fails!), Deleter 0 counts across shards (sees 1 -> aborts back to Active),
    //     Writer 0 cleans up its Creating row via CAS rm(expected). ---
    const w0Creating: RepoRecord = { status: "creating", gen: 0, writer: 0 };
    expect(
      await client.put(
        repo0Key,
        { status: w0Creating.status, gen: w0Creating.gen, writer: 0 },
        { ifAbsent: true },
      ),
    ).toMatchObject({ swapped: true });
    trace.step("writer_reserve", [0, 0, 0], {});

    expect(
      await client.put(
        nsKey,
        { status: "deleting", gen: 0 },
        { expected: { status: "active", gen: 0 } },
      ),
    ).toMatchObject({ swapped: true });
    trace.step("deleter_fence", [0], {});

    const w0Check = asNsRecord((await client.get(nsKey)).value);
    expect(w0Check).toEqual({ status: "deleting", gen: 0 });
    trace.step("writer_check_fence_fail", [0], {});

    const d0Count = await client.count(repoPrefix);
    expect(d0Count.count).toBe(1);
    trace.step("deleter_count_nonzero", [0], {});

    expect(
      await client.put(
        nsKey,
        { status: "active", gen: 0 },
        { expected: { status: "deleting", gen: 0 } },
      ),
    ).toMatchObject({ swapped: true });
    trace.step("deleter_abort", [0], {});

    expect(
      await client.rm(repo0Key, { expected: { status: "creating", gen: 0, writer: 0 } }),
    ).toMatchObject({ deleted: true });
    trace.step("writer_cleanup", [0], {});

    // --- Race 2: Writer 1 reserves -> passes fence -> promotes Ready -> repo deleted ->
    //     Deleter 0 fences -> counts 0 across shards -> finalizes Absent. ---
    expect(
      await client.put(repo0Key, { status: "creating", gen: 0, writer: 1 }, { ifAbsent: true }),
    ).toMatchObject({ swapped: true });
    trace.step("writer_reserve", [1, 0, 0], {});

    const w1Check = asNsRecord((await client.get(nsKey)).value);
    expect(w1Check).toEqual({ status: "active", gen: 0 });
    trace.step("writer_check_fence_pass", [1], {});

    expect(
      await client.put(
        repo0Key,
        { status: "ready", gen: 0 },
        { expected: { status: "creating", gen: 0, writer: 1 } },
      ),
    ).toMatchObject({ swapped: true });
    trace.step("writer_promote", [1], {});

    expect(await client.rm(repo0Key, { expected: { status: "ready", gen: 0 } })).toMatchObject({
      deleted: true,
    });
    trace.step("delete_repo", [0], {});

    expect(
      await client.put(
        nsKey,
        { status: "deleting", gen: 0 },
        { expected: { status: "active", gen: 0 } },
      ),
    ).toMatchObject({ swapped: true });
    trace.step("deleter_fence", [0], {});

    const d0Zero = await client.count(repoPrefix);
    expect(d0Zero.count).toBe(0);
    trace.step("deleter_count_zero", [0], {});

    expect(await client.rm(nsKey, { expected: { status: "deleting", gen: 0 } })).toMatchObject({
      deleted: true,
    });
    trace.step("deleter_finalize", [0], {});

    // --- Race 3: Namespace recreated with bumped gen=1; delayed Writer 0 (inc=0) reserves
    //     Creating(gen=0), re-checks fence, sees Active(gen=1) != Active(gen=0), aborts cleanly! ---
    expect(await client.put(nsKey, { status: "active", gen: 1 }, { ifAbsent: true })).toMatchObject(
      { swapped: true },
    );
    trace.step("recreate_namespace", [], {});

    expect(
      await client.put(repo0Key, { status: "creating", gen: 0, writer: 0 }, { ifAbsent: true }),
    ).toMatchObject({ swapped: true });
    trace.step("writer_reserve", [0, 0, 0], {});

    const delayedCheck = asNsRecord((await client.get(nsKey)).value);
    expect(delayedCheck).toEqual({ status: "active", gen: 1 });
    trace.step("writer_check_fence_fail", [0], {});

    expect(
      await client.rm(repo0Key, { expected: { status: "creating", gen: 0, writer: 0 } }),
    ).toMatchObject({ deleted: true });
    trace.step("writer_cleanup", [0], {});

    await expect(trace).toConformTo("spec/keystone-dekker-fence.spock", {
      model: "small",
      requireActions: [
        "writer_reserve",
        "writer_check_fence_pass",
        "writer_check_fence_fail",
        "writer_promote",
        "writer_cleanup",
        "delete_repo",
        "deleter_fence",
        "deleter_count_zero",
        "deleter_count_nonzero",
        "deleter_finalize",
        "deleter_abort",
        "recreate_namespace",
      ],
    });
  });
});
