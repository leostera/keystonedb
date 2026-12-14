import { env } from "cloudflare:test";
import { expect, test } from "vitest";
import { openKeystone, type KeystoneServiceEnv } from "@keystonedb/server";
import { typedTable } from "@keystonedb/client";

interface JobRow {
  readonly id: string;
  readonly status: "queued" | "done";
  readonly detail?: string;
}

test("workerd: openKeystone + typedTable + batchGet + batchRm + rmRange + dropTable across auto-splits", async () => {
  const db = openKeystone(env as unknown as KeystoneServiceEnv);
  const raw = db.open("w-bulk-dx-test");
  const jobs = typedTable<JobRow>(raw);

  // undefined optional property is omitted cleanly (Issue #2 #1)
  await jobs.batchPut(
    Array.from({ length: 12 }, (_, i) => ({
      key: [i < 6 ? "alpha" : "beta", String(i).padStart(2, "0")],
      value: {
        id: `j-${i}`,
        status: i % 2 === 0 ? ("done" as const) : ("queued" as const),
        detail: i % 2 === 0 ? undefined : `running-${i}`,
      },
    })),
  );

  const fetched = await jobs.batchGet([
    ["alpha", "00"],
    ["beta", "11"],
    ["missing", "99"],
  ]);
  expect(fetched[0]?.found).toBe(true);
  if (fetched[0]?.found) {
    expect(fetched[0].value).toEqual({ id: "j-0", status: "done" });
  }
  expect(fetched[1]?.found).toBe(true);
  if (fetched[1]?.found) {
    expect(fetched[1].value).toEqual({ id: "j-11", status: "queued", detail: "running-11" });
  }
  expect(fetched[2]?.found).toBe(false);

  const removed = await jobs.batchRm([
    ["alpha", "00"],
    { key: ["alpha", "01"], options: { expected: { id: "j-1", status: "done" } } },
  ]);
  expect(removed[0]?.deleted).toBe(true);
  expect(removed[1]?.deleted).toBe(false);

  const rangeRes = await jobs.rmRange(["alpha"]);
  expect(rangeRes).toEqual({ deleted: 5, hasMore: false });
  expect((await jobs.count(["alpha"])).count).toBe(0);
  expect((await jobs.count(["beta"])).count).toBe(6);

  const dropped = await jobs.dropTable();
  expect(dropped.deletedRows).toBe(6);
  expect(dropped.shardsDropped).toBeGreaterThanOrEqual(1);
  expect((await jobs.count([])).count).toBe(0);

  // Table is immediately reusable after dropTable!
  await jobs.put(["fresh", "01"], { id: "fresh", status: "done" });
  const afterDrop = await jobs.get(["fresh", "01"]);
  expect(afterDrop.found).toBe(true);
});
