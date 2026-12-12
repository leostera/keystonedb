import { env, SELF } from "cloudflare:test";
import { expect, it } from "vite-plus/test";

async function postJson<T>(path: string, body: unknown = {}): Promise<T> {
  const response = await SELF.fetch(`https://example.com${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  expect(response.status).toBe(200);
  return (await response.json()) as T;
}

it("health endpoint responds ok", async () => {
  const response = await SELF.fetch("https://example.com/health");
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual({ ok: true });
});

it("HTTP bridge validates request payloads with Valibot and returns 400 on invalid input", async () => {
  const badJson = await SELF.fetch("https://example.com/keystone/bad/put", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: "{not-json",
  });
  expect(badJson.status).toBe(400);
  expect(await badJson.json()).toEqual({ error: "INVALID_JSON" });

  const badSchema = await SELF.fetch("https://example.com/keystone/bad/put", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ key: "not-a-tuple", value: 1 }),
  });
  expect(badSchema.status).toBe(400);
  const body = (await badSchema.json()) as { error: string; issues: unknown[] };
  expect(body.error).toBe("INVALID_REQUEST");
  expect(body.issues.length).toBeGreaterThan(0);
});

it("KEYSTONE service binding RPC: env.KEYSTONE.open(table) supports put, CAS, get, rm, and scan", async () => {
  expect(env.KEYSTONE).toBeDefined();
  using users = env.KEYSTONE!.open("rpc-users");

  // Absent key returns GetResult { found: false, value: undefined }
  expect(await users.get(["user", 42n])).toEqual({ found: false, value: undefined });

  // Unconditional put + ifAbsent + CAS expected (including null & reordered keys)
  expect(await users.put(["user", 42n], { name: "Ada", active: true })).toMatchObject({
    swapped: true,
    value: { active: true, name: "Ada" },
    previous: undefined,
  });
  expect(await users.put(["user", 42n], { name: "Grace" }, { ifAbsent: true })).toMatchObject({
    swapped: false,
    value: { active: true, name: "Ada" },
    previous: { active: true, name: "Ada" },
  });
  expect(
    await users.put(
      ["user", 42n],
      { name: "Ada Lovelace", active: true },
      { expected: { active: true, name: "Ada" } },
    ),
  ).toMatchObject({
    swapped: true,
    value: { active: true, name: "Ada Lovelace" },
    previous: { active: true, name: "Ada" },
  });

  // Stored null is distinct from missing
  await users.put(["user", 43n], null);
  expect(await users.get(["user", 43n])).toMatchObject({ found: true, value: null });
  expect(await users.get(["user", 42n])).toMatchObject({
    found: true,
    value: { active: true, name: "Ada Lovelace" },
  });

  // Paginated scan returns plain TupleKey entries and self-contained opaque cursor
  await users.put(["user", 44n], { name: "Grace" });
  await users.put(["other", 1n], { name: "OutsidePrefix" });
  const page1 = await users.scan(["user"], { limit: 2 });
  expect(page1.entries).toEqual([
    { key: ["user", 42n], value: { active: true, name: "Ada Lovelace" } },
    { key: ["user", 43n], value: null },
  ]);
  expect(page1.cursor).not.toBeNull();

  // Pass cursor directly to scan(cursor, { limit }) without repeating prefix;
  // cursor preserves the original ["user"] upper bound so ["other", 1n] is excluded!
  const page2 = await users.scan(page1.cursor!, { limit: 2 });
  expect(page2.entries).toEqual([{ key: ["user", 44n], value: { name: "Grace" } }]);
  expect(page2.cursor).toBeNull();

  // Reverse scan (direction: "desc") returns descending order and preserves direction in cursor
  const descPage1 = await users.scan(["user"], { direction: "desc", limit: 2 });
  expect(descPage1.entries).toEqual([
    { key: ["user", 44n], value: { name: "Grace" } },
    { key: ["user", 43n], value: null },
  ]);
  expect(descPage1.cursor).not.toBeNull();
  const descPage2 = await users.scan(descPage1.cursor!, { limit: 2 });
  expect(descPage2.entries).toEqual([
    { key: ["user", 42n], value: { active: true, name: "Ada Lovelace" } },
  ]);
  expect(descPage2.cursor).toBeNull();

  // CAS rm enforces canonical JSON match before deleting
  expect(await users.rm(["user", 44n], { expected: { name: "Wrong" } })).toMatchObject({
    deleted: false,
    previous: { name: "Grace" },
  });
  expect(await users.rm(["user", 44n], { expected: { name: "Grace" } })).toMatchObject({
    deleted: true,
    previous: { name: "Grace" },
  });
  expect(await users.get(["user", 44n])).toEqual({ found: false, value: undefined });

  // rm deletes key and returns previous value (including null)
  expect(await users.rm(["user", 43n], { expected: null })).toMatchObject({
    deleted: true,
    previous: null,
  });
  expect(await users.get(["user", 43n])).toEqual({ found: false, value: undefined });
});

it("KEYSTONE put, CAS, JSON values (including null), get, rm, splits, cache healing, and scan", async () => {
  const table = "test-table";

  // get on absent key returns { found: false }
  const missing = await postJson<{ found: boolean; value?: unknown }>(`/keystone/${table}/get`, {
    key: ["acc-1", "ns-1", "missing"],
  });
  expect(missing).toEqual({ found: false });

  // Storing JSON null is distinct from key absence
  expect(
    await postJson(`/keystone/${table}/put`, {
      key: ["acc-1", "ns-1", "nullable"],
      value: null,
      condition: { ifAbsent: true },
    }),
  ).toMatchObject({ swapped: true, value: null });
  expect(
    await postJson(`/keystone/${table}/get`, { key: ["acc-1", "ns-1", "nullable"] }),
  ).toMatchObject({
    found: true,
    value: null,
  });
  expect(
    await postJson(`/keystone/${table}/put`, {
      key: ["acc-1", "ns-1", "nullable"],
      value: { upgraded: true },
      condition: { expected: null },
    }),
  ).toMatchObject({ swapped: true, value: { upgraded: true }, previous: null });
  expect(
    await postJson(`/keystone/${table}/rm`, {
      key: ["acc-1", "ns-1", "nullable"],
      condition: { expected: { upgraded: false } },
    }),
  ).toMatchObject({
    deleted: false,
    previous: { upgraded: true },
  });
  expect(
    await postJson(`/keystone/${table}/rm`, {
      key: ["acc-1", "ns-1", "nullable"],
      condition: { expected: { upgraded: true } },
    }),
  ).toMatchObject({
    deleted: true,
    previous: { upgraded: true },
  });

  for (let i = 0; i < 12; i++) {
    const name = `repo-${String(i).padStart(2, "0")}`;
    const res = await postJson<{ swapped: boolean; value?: unknown }>(`/keystone/${table}/put`, {
      key: ["acc-1", "ns-1", name],
      value: { id: i, tag: `id-${i}` },
      condition: { ifAbsent: true },
    });
    expect(res).toMatchObject({ swapped: true, value: { id: i, tag: `id-${i}` } });
  }

  // ifAbsent on existing key returns swapped: false with current value
  const dup = await postJson<{ swapped: boolean; value?: unknown }>(`/keystone/${table}/put`, {
    key: ["acc-1", "ns-1", "repo-05"],
    value: { id: 999 },
    condition: { ifAbsent: true },
  });
  expect(dup).toMatchObject({
    swapped: false,
    value: { id: 5, tag: "id-5" },
    previous: { id: 5, tag: "id-5" },
  });

  // CAS swaps regardless of object key insertion order and rejects mismatches
  const badCas = await postJson<{ swapped: boolean; value?: unknown }>(`/keystone/${table}/put`, {
    key: ["acc-1", "ns-1", "repo-05"],
    value: { id: 5, tag: "id-5-v2" },
    condition: { expected: { id: 5, tag: "wrong" } },
  });
  expect(badCas).toMatchObject({ swapped: false, value: { id: 5, tag: "id-5" } });

  const goodCas = await postJson<{
    swapped: boolean;
    value?: unknown;
    previous?: unknown;
  }>(`/keystone/${table}/put`, {
    key: ["acc-1", "ns-1", "repo-05"],
    value: { id: 5, tag: "id-5-v2" },
    condition: { expected: { tag: "id-5", id: 5 } },
  });
  expect(goodCas).toMatchObject({
    swapped: true,
    value: { id: 5, tag: "id-5-v2" },
    previous: { id: 5, tag: "id-5" },
  });

  // Exact prefix count before split
  expect(
    await postJson<{ count: number }>(`/keystone/${table}/count`, { prefix: ["acc-1", "ns-1"] }),
  ).toEqual({
    count: 12,
  });

  // Split shards so we definitely have >= 2 shards
  const beforeSplit = await postJson<{
    rootId: string;
    routeCount: number;
    shards: Array<{
      shardId: string;
      status: string;
      rowCount: number;
      rightShardId: string | null;
    }>;
  }>(`/keystone/${table}/stats`, { live: true });
  for (const shard of beforeSplit.shards) {
    if (shard.rowCount >= 4) {
      const res = await postJson<{ split: boolean; rightShardId: string | null }>(
        `/keystone/${table}/split`,
        { shardId: shard.shardId },
      );
      expect(res.split).toBe(true);
    }
  }

  // rm() deletes a key across split shards
  const removed = await postJson<{ deleted: boolean; previous?: unknown }>(
    `/keystone/${table}/rm`,
    {
      key: ["acc-1", "ns-1", "repo-09"],
    },
  );
  expect(removed).toMatchObject({ deleted: true, previous: { id: 9, tag: "id-9" } });

  // Exact prefix count across split shards reflects the delete immediately
  expect(
    await postJson<{ count: number }>(`/keystone/${table}/count`, { prefix: ["acc-1", "ns-1"] }),
  ).toEqual({
    count: 11,
  });

  const afterSplit = await postJson<{
    rootId: string;
    routeCount: number;
    shards: Array<{
      shardId: string;
      status: string;
      rowCount: number;
      rightShardId: string | null;
    }>;
  }>(`/keystone/${table}/stats`, { live: true });
  expect(afterSplit.shards.length).toBeGreaterThanOrEqual(2);
  expect(afterSplit.shards.reduce((sum, shard) => sum + shard.rowCount, 0)).toBe(11);

  // 1-RPC router stats exposes shard topology, liveBytes, and rps without walking shards
  const routerStats = await postJson<{
    rootId: string;
    routeCount: number;
    totalRows: number;
    totalLiveBytes: number;
    totalRps: number;
    shards: Array<{
      shardId: string;
      splitKeyHex: string;
      hiHex: string | null;
      status: string;
      rowCount: number;
      liveBytes: number;
      rps: number;
      rightShardId: string | null;
    }>;
  }>(`/keystone/${table}/stats`);
  expect(routerStats.routeCount).toBeGreaterThanOrEqual(2);
  expect(routerStats.shards.length).toBe(routerStats.routeCount);
  expect(routerStats.totalLiveBytes).toBeGreaterThan(0);

  // Evict isolate RAM cache and verify reads + scan
  await postJson(`/keystone/${table}/evict-cache`);
  expect(await postJson(`/keystone/${table}/get`, { key: ["acc-1", "ns-1", "repo-09"] })).toEqual({
    found: false,
  });
  expect(
    await postJson(`/keystone/${table}/get`, { key: ["acc-1", "ns-1", "repo-05"] }),
  ).toMatchObject({
    found: true,
    value: { id: 5, tag: "id-5-v2" },
  });

  const scanned: string[] = [];
  let cursor: string | null = null;
  while (true) {
    const page: { entries: Array<{ key: unknown[]; value: unknown }>; cursor: string | null } =
      await postJson(
        `/keystone/${table}/scan`,
        cursor !== null ? { cursor, limit: 3 } : { prefix: ["acc-1", "ns-1"], limit: 3 },
      );
    for (const entry of page.entries) {
      scanned.push(String(entry.key[2]));
    }
    if (page.cursor === null) break;
    cursor = page.cursor;
  }

  expect(scanned).toEqual(
    Array.from({ length: 12 }, (_, i) => `repo-${String(i).padStart(2, "0")}`).filter(
      (name) => name !== "repo-09",
    ),
  );

  // Evict cache again and verify descending HTTP pagination matches exact reverse of asc
  await postJson(`/keystone/${table}/evict-cache`);
  const scannedDesc: string[] = [];
  let descCursor: string | null = null;
  let firstDescCursor: string | null = null;
  while (true) {
    const page: { entries: Array<{ key: unknown[]; value: unknown }>; cursor: string | null } =
      await postJson(
        `/keystone/${table}/scan`,
        descCursor !== null
          ? { cursor: descCursor, limit: 3 }
          : { prefix: ["acc-1", "ns-1"], direction: "desc", limit: 3 },
      );
    for (const entry of page.entries) {
      scannedDesc.push(String(entry.key[2]));
    }
    if (firstDescCursor === null && page.cursor !== null) {
      firstDescCursor = page.cursor;
    }
    if (page.cursor === null) break;
    descCursor = page.cursor;
  }
  expect(scannedDesc).toEqual([...scanned].reverse());

  // Invalid direction and contradicting cursor direction both return 400
  const badDir = await SELF.fetch(`https://example.com/keystone/${table}/scan`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ prefix: ["acc-1", "ns-1"], direction: "sideways", limit: 3 }),
  });
  expect(badDir.status).toBe(400);

  expect(firstDescCursor).not.toBeNull();
  const mismatchDir = await SELF.fetch(`https://example.com/keystone/${table}/scan`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ cursor: firstDescCursor, direction: "asc", limit: 3 }),
  });
  expect(mismatchDir.status).toBe(400);
});
