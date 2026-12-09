import { afterEach, describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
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
  KEYSTONE_TRACE,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  type SplitCopyPayload,
} from "@keystonedb/shared";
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

function valToInt(value: unknown): number {
  if (!(value instanceof Uint8Array)) throw new Error("expected Uint8Array value");
  const decoded = EncodedValue.parse(value).decode();
  if (typeof decoded !== "number") throw new Error("expected numeric value");
  return decoded;
}

function shardNum(shardId: unknown): number {
  if (typeof shardId !== "string") throw new Error("expected shardId string");
  return Number(shardId.replace("shard-", ""));
}

describe("spec/keystone-shard.spock runtime trace conformance", () => {
  test("KeystoneShardCore conforms to spec/keystone-shard.spock across put, cas, rm, splits, late copy, abort, and scan", async () => {
    const shards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 3; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot();
      shards.set(i, core);
    }

    const trace = createTrace({
      _published: [0],
      _oracle: [],
      _ever: [],
    });

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec !== "keystone-shard") return;
      if (ev.action === "put") {
        const s = shardNum(ev.detail["shardId"]);
        const k = keyToInt(ev.detail["key"]);
        const v = valToInt(ev.detail["value"]);
        trace.step("put", [s, k, v], {});
      } else if (ev.action === "cas") {
        const s = shardNum(ev.detail["shardId"]);
        const k = keyToInt(ev.detail["key"]);
        const expectedRaw = ev.detail["expected"];
        const expected = expectedRaw === null ? "None" : { Some: valToInt(expectedRaw) };
        const v = valToInt(ev.detail["value"]);
        trace.step("cas", [s, k, expected, v], {});
      } else if (ev.action === "rm") {
        const s = shardNum(ev.detail["shardId"]);
        const k = keyToInt(ev.detail["key"]);
        trace.step("rm", [s, k], {});
      } else if (ev.action === "rm_cas") {
        const s = shardNum(ev.detail["shardId"]);
        const k = keyToInt(ev.detail["key"]);
        const expected = valToInt(ev.detail["expected"]);
        trace.step("rm_cas", [s, k, expected], {});
      } else if (ev.action === "split_begin") {
        const s = shardNum(ev.detail["shardId"]);
        const r = shardNum(ev.detail["rightShardId"]);
        const mid = keyToInt(ev.detail["mid"]);
        trace.step("split_begin", [s, r, mid], {});
      } else if (ev.action === "split_copy") {
        const r = shardNum(ev.detail["shardId"]);
        trace.step("split_copy", [r], {});
      } else if (ev.action === "split_commit") {
        const s = shardNum(ev.detail["shardId"]);
        trace.step("split_commit", [s], {});
      } else if (ev.action === "split_abort") {
        const s = shardNum(ev.detail["shardId"]);
        trace.step("split_abort", [s], {});
      }
    });

    const v0 = EncodedValue.encode(0);
    const k0 = OrderedTerm.encode([0]);
    const k1 = OrderedTerm.encode([1]);
    const k2 = OrderedTerm.encode([2]);

    // 1. Insert key 1 via CAS(None -> 0) and key 0 via unconditional put
    expect(shards.get(0)!.put(k1, v0, null)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(0)!.put(k0, v0)).toMatchObject({ ok: true, swapped: true });

    // 2. Start a scan (scan id 0) after keys 0 and 1 exist
    trace.step("scan_start", [0], {});

    // 3. Begin split of shard 0 into shard 1 at mid=1, then ABORT it
    const abortedPayload = shards.get(0)!.beginSplit(ShardId.parse("shard-1"), k1);
    expect(abortedPayload).not.toBeNull();
    expect(shards.get(0)!.abortSplit()).toBe(true);

    // 4. Begin split of shard 0 into fresh shard 2 at mid=1
    const copyPayload: SplitCopyPayload | null = shards
      .get(0)!
      .beginSplit(ShardId.parse("shard-2"), k1);
    expect(copyPayload).not.toBeNull();

    // 5. While splitting at mid=1, CAS key 0 (< mid) on shard 0
    expect(shards.get(0)!.put(k0, v0, v0)).toMatchObject({ ok: true, swapped: true });

    // 6. Deliver split copy to shard 2 and commit split on shard 0
    expect(shards.get(2)!.applySplitCopy(copyPayload!).applied).toBe(true);
    expect(shards.get(0)!.commitSplit()).not.toBeNull();

    // 7. Put key 2 on shard 2, delete via rm, re-insert, delete via CAS rm_cas, then replay a LATE split_copy!
    expect(shards.get(2)!.put(k2, v0)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(2)!.rm(k2)).toMatchObject({ ok: true, deleted: true });
    expect(shards.get(2)!.put(k2, v0)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(2)!.rm(k2, v0)).toMatchObject({ ok: true, deleted: true });
    expect(shards.get(2)!.applySplitCopy(copyPayload!).applied).toBe(false);
    expect(shards.get(2)!.get(k2)).toEqual({ ok: true, found: false });

    // 8. Drive keyset scan across the split (shard 0 -> emits 0 -> advances to shard 2 -> emits 1 -> done)
    const page0 = shards.get(0)!.scanPage(Cursor.at(k0), null, 10);
    expect(page0.ok).toBe(true);
    if (!page0.ok) throw new Error("expected ok page");
    for (const entry of page0.entries) {
      trace.step("scan_emit", [0, entry.key.decode()[0]], {});
    }
    expect(page0.nextShardId).toBe("shard-2");
    trace.step("scan_advance", [0], {});

    const page2 = shards.get(2)!.scanPage(page0.nextCursor!, null, 10);
    expect(page2.ok).toBe(true);
    if (!page2.ok) throw new Error("expected ok page");
    for (const entry of page2.entries) {
      trace.step("scan_emit", [0, entry.key.decode()[0]], {});
    }
    expect(page2.nextCursor).toBeNull();

    await expect(trace).toConformTo("spec/keystone-shard.spock", {
      model: "scan_splits",
      requireActions: [
        "put",
        "cas",
        "rm",
        "rm_cas",
        "split_begin",
        "split_copy",
        "split_commit",
        "split_abort",
        "scan_start",
        "scan_emit",
        "scan_advance",
      ],
    });
  });

  test("KeystoneShardCore.countRange conforms to spec/keystone-shard.spock across splits and MOVED", async () => {
    const shards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 2; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot();
      shards.set(i, core);
    }

    const trace = createTrace({
      _published: [0],
      _oracle: [],
    });

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec !== "keystone-shard") return;
      const d = ev.detail;
      if (ev.action === "put") {
        trace.step("put", [shardNum(d["shardId"]), keyToInt(d["key"]), 0], {});
      } else if (ev.action === "rm") {
        trace.step("rm", [shardNum(d["shardId"]), keyToInt(d["key"])], {});
      } else if (ev.action === "split_begin") {
        trace.step(
          "split_begin",
          [shardNum(d["shardId"]), shardNum(d["rightShardId"]), keyToInt(d["mid"])],
          {},
        );
      } else if (ev.action === "split_copy") {
        trace.step("split_copy", [shardNum(d["shardId"])], {});
      } else if (ev.action === "split_commit") {
        trace.step("split_commit", [shardNum(d["shardId"])], {});
      } else if (ev.action === "count_step") {
        trace.step("count_step", [Number(d["countId"])], {});
      }
    });

    const k0 = OrderedTerm.encode([0]);
    const k1 = OrderedTerm.encode([1]);
    const v0 = EncodedValue.encode("v0");

    expect(shards.get(0)!.put(k0, v0)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(0)!.put(k1, v0)).toMatchObject({ ok: true, swapped: true });

    // Start range count over [0, 2) BEFORE splitting shard 0 at mid=1
    trace.step("count_start", [0, 0, 2], {});

    const payload = shards.get(0)!.beginSplit(ShardId.parse("shard-1"), k1);
    expect(payload).not.toBeNull();
    expect(shards.get(1)!.applySplitCopy(payload!).applied).toBe(true);
    expect(shards.get(0)!.commitSplit()).not.toBeNull();

    // Count across the split: shard 0 owns [0, 1) -> 1 row, nextShardId = shard-1; shard 1 owns [1, 2) -> 1 row
    const step0 = shards.get(0)!.countRange(Cursor.at(k0), null, 0);
    expect(step0.ok).toBe(true);
    if (!step0.ok) throw new Error("expected ok count step");
    expect(step0.count).toBe(1);
    expect(step0.nextShardId).toBe("shard-1");

    const step1 = shards.get(1)!.countRange(step0.nextCursor!, null, 0);
    expect(step1.ok).toBe(true);
    if (!step1.ok) throw new Error("expected ok count step");
    expect(step1.count).toBe(1);
    expect(step1.nextCursor).toBeNull();
    expect(step0.count + step1.count).toBe(2);

    await expect(trace).toConformTo("spec/keystone-shard.spock", {
      model: "count_splits",
      requireActions: [
        "put",
        "split_begin",
        "split_copy",
        "split_commit",
        "count_start",
        "count_step",
      ],
    });
  });

  test("KeystoneClient + KeystoneShardCore descending scan conforms to spec/keystone-shard.spock across splits and stale predecessor right-chase", async () => {
    const shards = new Map<number, KeystoneShardCore>();
    for (let i = 0; i < 3; i++) {
      const host = createNodeSqliteHost();
      const core = new KeystoneShardCore(ShardId.parse(`shard-${i}`), host.sql, host.tx);
      if (i === 0) core.initRoot();
      shards.set(i, core);
    }

    const trace = createTrace({
      _published: [0],
      _oracle: [],
      _ever: [],
    });

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec !== "keystone-shard") return;
      if (ev.action === "put") {
        trace.step(
          "put",
          [
            shardNum(ev.detail["shardId"]),
            keyToInt(ev.detail["key"]),
            valToInt(ev.detail["value"]),
          ],
          {},
        );
      } else if (ev.action === "split_begin") {
        trace.step(
          "split_begin",
          [
            shardNum(ev.detail["shardId"]),
            shardNum(ev.detail["rightShardId"]),
            keyToInt(ev.detail["mid"]),
          ],
          {},
        );
      } else if (ev.action === "split_copy") {
        trace.step("split_copy", [shardNum(ev.detail["shardId"])], {});
      } else if (ev.action === "split_commit") {
        trace.step("split_commit", [shardNum(ev.detail["shardId"])], {});
      } else if (ev.action === "desc_scan_start") {
        trace.step("desc_scan_start", [ev.detail["scanId"], shardNum(ev.detail["shardId"])], {});
      } else if (ev.action === "desc_scan_moved") {
        trace.step("desc_scan_chase", [ev.detail["scanId"]], {});
      } else if (ev.action === "desc_scan_page") {
        const scanId = ev.detail["scanId"];
        const keys = Array.isArray(ev.detail["keys"]) ? ev.detail["keys"] : [];
        let lastKey: number | null = null;
        for (const rawKey of keys) {
          lastKey = keyToInt(rawKey);
          trace.step("desc_scan_emit", [scanId, lastKey], {});
        }
        if (
          ev.detail["exhausted"] === true &&
          shardNum(ev.detail["shardId"]) === 0 &&
          lastKey !== 0
        ) {
          trace.step("desc_scan_step_left", [scanId, 0], {});
        }
      } else if (ev.action === "desc_scan_step_left") {
        trace.step(
          "desc_scan_step_left",
          [ev.detail["scanId"], shardNum(ev.detail["toShardId"])],
          {},
        );
      }
    });

    const v0 = EncodedValue.encode(0);
    const k0 = OrderedTerm.encode([0]);
    const k1 = OrderedTerm.encode([1]);
    const k2 = OrderedTerm.encode([2]);

    // Populate keys 0, 1, 2 on shard 0
    expect(shards.get(0)!.put(k0, v0)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(0)!.put(k1, v0)).toMatchObject({ ok: true, swapped: true });
    expect(shards.get(0)!.put(k2, v0)).toMatchObject({ ok: true, swapped: true });

    // Split shard 0 at mid=2 into shard 1 -> shard-0 [0, 2), shard-1 [2, 3)
    const copy1 = shards.get(0)!.beginSplit(ShardId.parse("shard-1"), k2);
    expect(copy1).not.toBeNull();
    expect(shards.get(1)!.applySplitCopy(copy1!).applied).toBe(true);
    expect(shards.get(0)!.commitSplit()).not.toBeNull();

    // Split shard 0 at mid=1 into shard 2 -> shard-0 [0, 1), shard-2 [1, 2), shard-1 [2, 3)
    const copy2 = shards.get(0)!.beginSplit(ShardId.parse("shard-2"), k1);
    expect(copy2).not.toBeNull();
    expect(shards.get(2)!.applySplitCopy(copy2!).applied).toBe(true);
    expect(shards.get(0)!.commitSplit()).not.toBeNull();

    // Client has STALE cache knowing only shard-0 and shard-1 (NOT shard-2!)
    // so stepping left from shard-1 hits shard-0 -> MOVED -> chases right to shard-2!
    const staleCache = new IsolateRouteCache(ShardId.parse("shard-0"));
    staleCache.learn(k2, ShardId.parse("shard-1"));

    const client = new KeystoneClient({
      rootShardId: ShardId.parse("shard-0"),
      cache: staleCache,
      onRetryDelay: async () => {},
      getShard: (shardId): KeystoneShardClientStub => {
        const core = shards.get(shardNum(shardId));
        if (core === undefined) throw new Error(`unknown shard ${shardId}`);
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
        };
      },
    });

    const result = await client.scan([], { direction: "desc", limit: 10, traceScanId: 0 });
    expect(result.entries.map((entry) => entry.key.decode())).toEqual([[2], [1], [0]]);
    expect(result.cursor).toBeNull();

    await expect(trace).toConformTo("spec/keystone-shard.spock", {
      model: "desc_scan_splits",
      requireActions: [
        "put",
        "split_begin",
        "split_copy",
        "split_commit",
        "desc_scan_start",
        "desc_scan_chase",
        "desc_scan_emit",
        "desc_scan_step_left",
      ],
    });
  });
});
