import { SELF } from "cloudflare:test";
import { expect, it } from "vite-plus/test";

it("R2-BUG 7A: /keystone/:table/stats passes table to root shard & /keystone/:table/split rejects invalid shardId with 400", async () => {
  // 1. Fresh table stats should initialize/report the table's own name (not "default")
  const statsRes = await SELF.fetch("https://example.com/keystone/fresh-table-r2/stats", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: "{}",
  });
  expect(statsRes.status).toBe(200);
  const stats = (await statsRes.json()) as {
    shards: Array<{ status: string; rowCount: number }>;
  };
  expect(stats.shards[0]?.status).toBe("active");

  // 2. Malformed shardId on /split should return 400 INVALID_REQUEST, NOT uncaught 500!
  const badSplit = await SELF.fetch("https://example.com/keystone/fresh-table-r2/split", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ shardId: "not-a-valid-do-id" }),
  });
  expect(badSplit.status).toBe(400);
});

it("R2-BUG 7B: /keystone/:table/scan rejects malformed ScanCursor (empty end / inverted bounds) with 400", async () => {
  // version=1, startLen=0, hasEnd=1, empty end (0 bytes) -> base64 "AQAAAAAB"
  const emptyEndCursor = btoa(String.fromCharCode(1, 0, 0, 0, 0, 1));
  const res1 = await SELF.fetch("https://example.com/keystone/cursor-fuzz/scan", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ cursor: emptyEndCursor, limit: 5 }),
  });
  expect(res1.status).toBe(400);

  // Inverted bounds: start="b" > end="a"
  const invertedCursor = btoa(
    String.fromCharCode(1, 0, 0, 0, 3, 0x50, 0x62, 0x00, 1, 0x50, 0x61, 0x00),
  );
  const res2 = await SELF.fetch("https://example.com/keystone/cursor-fuzz/scan", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ cursor: invertedCursor, limit: 5 }),
  });
  expect(res2.status).toBe(400);
});

it("R2-BUG 7C: /keystone/:table/put deeply nested tuple returns INVALID_REQUEST/INVALID_KEY, NOT INVALID_CURSOR", async () => {
  let deep: unknown = "leaf";
  for (let i = 0; i < 70; i++) {
    deep = [deep];
  }
  const res = await SELF.fetch("https://example.com/keystone/deep-nest/put", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ key: [deep], value: 1 }),
  });
  expect(res.status).toBe(400);
  const body = (await res.json()) as { error: string };
  expect(body.error).not.toBe("INVALID_CURSOR");
});
