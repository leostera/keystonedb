import { afterEach, describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { KeystoneClient, MemoryReadCacheStore, KeystoneReadCache } from "@keystonedb/client";
import { KeystoneShardCore } from "@keystonedb/server/core";
import {
  EncodedValue,
  OrderedTerm,
  ShardId,
  KEYSTONE_TRACE,
  toWireGetResult,
  toWirePutResult,
  toWireRmResult,
  toWireScanPageResult,
  type JsonObject,
  type JsonValue,
  type TupleKey,
} from "@keystonedb/shared";
import { createNodeSqliteHost } from "./sqlite-host.ts";

afterEach(() => {
  KEYSTONE_TRACE.setListener(null);
});

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isReadyRow(value: JsonValue): boolean {
  return isJsonObject(value) && value["status"] === "ready";
}

function extractRev(value: unknown): number {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("expected object value with numeric rev");
  }
  const rev: unknown = Reflect.get(value, "rev");
  if (typeof rev !== "number") {
    throw new Error("expected numeric rev in trace detail");
  }
  return rev;
}

function requireNumber(value: unknown, field: string): number {
  if (typeof value !== "number") {
    throw new Error(`expected numeric ${field} in trace detail`);
  }
  return value;
}

function requireBoolean(value: unknown, field: string): boolean {
  if (typeof value !== "boolean") {
    throw new Error(`expected boolean ${field} in trace detail`);
  }
  return value;
}

function createLocalKeystoneClient(shard: KeystoneShardCore): KeystoneClient {
  return new KeystoneClient({
    rootShardId: ShardId.parse("shard-0"),
    getShard: () => ({
      put: async (keyBytes, valueBytes, expectedBytes) =>
        toWirePutResult(
          shard.put(
            OrderedTerm.parse(keyBytes),
            EncodedValue.parse(valueBytes),
            expectedBytes === undefined
              ? undefined
              : expectedBytes === null
                ? null
                : EncodedValue.parse(expectedBytes),
          ),
        ),
      get: async (keyBytes) => toWireGetResult(shard.get(OrderedTerm.parse(keyBytes))),
      rm: async (keyBytes) => toWireRmResult(shard.rm(OrderedTerm.parse(keyBytes))),
      scanPage: async (cursorBytes, endBoundBytes, limit) =>
        toWireScanPageResult(
          shard.scanPage(
            OrderedTerm.parse(cursorBytes).toCursor(),
            endBoundBytes !== null ? OrderedTerm.parse(endBoundBytes).toCursor() : null,
            limit,
          ),
        ),
    }),
  });
}

describe("spec/keystone-read-cache.spock runtime trace conformance", () => {
  test("KeystoneReadCache across 2 colos over KeystoneClient + KeystoneShardCore conforms to spec/keystone-read-cache.spock", async () => {
    const host = createNodeSqliteHost();
    const shard = new KeystoneShardCore(ShardId.parse("shard-0"), host.sql, host.tx);
    shard.initRoot();

    const client0 = createLocalKeystoneClient(shard);
    const client1 = createLocalKeystoneClient(shard);

    let logicalNow = 0;
    const swrQueue0: Promise<unknown>[] = [];
    const swrQueue1: Promise<unknown>[] = [];

    const colo0 = new KeystoneReadCache(client0, {
      namespace: "records",
      ttlMs: 2,
      staleAfterMs: 1,
      shouldCache: isReadyRow,
      l1: new MemoryReadCacheStore(8),
      l2: new MemoryReadCacheStore(8),
      waitUntil: (promise) => {
        swrQueue0.push(promise);
      },
      now: () => logicalNow,
      traceColo: 0,
    });

    const colo1 = new KeystoneReadCache(client1, {
      namespace: "records",
      ttlMs: 2,
      staleAfterMs: 1,
      shouldCache: isReadyRow,
      l1: new MemoryReadCacheStore(8),
      l2: new MemoryReadCacheStore(8),
      waitUntil: (promise) => {
        swrQueue1.push(promise);
      },
      now: () => logicalNow,
      traceColo: 1,
    });

    const trace = createTrace({
      shard: "None",
      now: 0,
      _local_deleted: [],
      _stale_from_self: [],
    });

    const advanceTick = (): void => {
      logicalNow += 1;
      trace.step("tick", [], { now: logicalNow });
    };

    KEYSTONE_TRACE.setListener((ev) => {
      if (ev.spec !== "keystone-read-cache") return;
      const colo = requireNumber(ev.detail["colo"], "colo");
      if (ev.action === "put") {
        const rev = extractRev(ev.detail["value"]);
        const cacheable = requireBoolean(ev.detail["cacheable"], "cacheable");
        trace.step("put", [colo, rev, cacheable], {});
      } else if (ev.action === "delete") {
        trace.step("delete", [colo], {});
      } else if (ev.action === "get") {
        trace.step("get", [colo], {});
      } else if (ev.action === "swr_refresh") {
        trace.step("swr_refresh", [colo], {});
      } else if (ev.action === "cache_expire") {
        trace.step("cache_expire", [colo], {});
      }
    });

    const key: TupleKey = ["artifact", "hot-key"];

    // t=0: Negative lookup on colo 0 must not be cached.
    expect(await colo0.get(key)).toEqual({ found: false, value: undefined });

    // t=0: Colo 1 creates an uncacheable ("pending") row -> colo 0 sees it immediately without caching.
    expect((await colo1.put(key, { status: "pending", rev: 0 })).swapped).toBe(true);
    expect(await colo0.get(key)).toMatchObject({
      found: true,
      value: { status: "pending", rev: 0 },
    });

    // t=0: Colo 1 transitions row to cacheable ("ready") -> both colos populate caches.
    expect((await colo1.put(key, { status: "ready", rev: 0 })).swapped).toBe(true);
    expect(await colo0.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 0 } });
    expect(await colo1.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 0 } });

    // t=0: Warm cache hit on colo 0.
    expect(await colo0.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 0 } });

    // t=1: Colo 1 overwrites to rev=1 (evicting colo 1's cache), then reads its own write.
    advanceTick();
    expect((await colo1.put(key, { status: "ready", rev: 1 })).swapped).toBe(true);
    expect(await colo1.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 1 } });

    // t=1: Colo 0 hits stale window (age 1 >= staleAfterMs 1, < ttlMs 2), serves rev=0, triggers SWR.
    expect(await colo0.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 0 } });
    expect(swrQueue0.length).toBe(1);
    await Promise.all(swrQueue0.splice(0));

    // t=1: After SWR completes, colo 0 serves fresh rev=1 from cache.
    expect(await colo0.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 1 } });

    // t=2: Explicit cache expiration on colo 1, then colo 0 deletes key and observes RYD immediately.
    advanceTick();
    await colo1.invalidate(key);
    expect((await colo0.rm(key)).deleted).toBe(true);
    expect(await colo0.get(key)).toEqual({ found: false, value: undefined });

    // t=3..4: Advance clock to TTL horizon and recreate on colo 1 -> immediately visible on colo 0.
    advanceTick();
    advanceTick();
    expect((await colo1.put(key, { status: "ready", rev: 0 })).swapped).toBe(true);
    expect(await colo0.get(key)).toMatchObject({ found: true, value: { status: "ready", rev: 0 } });

    await expect(trace).toConformTo("spec/keystone-read-cache.spock", {
      model: "two_colos",
      requireActions: ["put", "delete", "get", "swr_refresh", "cache_expire", "tick"],
    });
  });
});
