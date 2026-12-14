import { describe, expect, test } from "bun:test";
import { KeystoneColocationError, LamportVersion, type JsonValue } from "@keystonedb/shared";
import { KeystoneReadCache } from "../src/read-cache.js";
import { createMemoryKeystone } from "../src/testing.js";
import { typedTable, type StandardSchemaV1 } from "../src/typed-table.js";

interface JobRecord {
  readonly id: string;
  readonly status: "queued" | "running" | "done";
  readonly replay?: string | undefined;
  readonly detail?: string | undefined;
}

describe("Official in-memory test double (createMemoryKeystone / MemoryKeystoneTable)", () => {
  test("matches production tuple ordering, undefined-property omission, batch ops, rmRange, count, scan, and dropTable", async () => {
    const db = createMemoryKeystone();
    db.setNow(1_000_000);
    const jobs = db.open("jobs");

    // Issue #2 #1: undefined object properties are omitted cleanly (matching JSON.stringify).
    // semguard: -typescript/no-as-cast -- intentionally testing runtime omission of undefined properties
    const put1 = await jobs.put(["job", "j1"], {
      id: "j1",
      status: "done",
      replay: undefined,
      detail: undefined,
    } as unknown as JsonValue);
    expect(put1.swapped).toBe(true);
    expect(put1.value).toEqual({ id: "j1", status: "done" });

    // Nested invalid value reports exact table + key + JSON path!
    let errMsg = "";
    try {
      await jobs.put(["job", "bad"], { nested: { score: Number.NaN } });
    } catch (err) {
      errMsg = (err as Error).message;
    }
    expect(errMsg).toContain('jobs["job","bad"]: $.nested.score');

    // batchPut + batchGet + count + ASC/DESC paginated scan
    await jobs.batchPut([
      { key: ["job", "j2"], value: { id: "j2", status: "queued" } },
      { key: ["job", "j3"], value: { id: "j3", status: "running" }, options: { ttlMs: 500 } },
      { key: ["job", "j4"], value: { id: "j4", status: "done" } },
      { key: ["other", "o1"], value: { keep: true } },
    ]);

    expect((await jobs.count(["job"])).count).toBe(4);
    const got = await jobs.batchGet([
      ["job", "j1"],
      ["job", "j3"],
      ["job", "missing"],
    ]);
    expect(got[0]?.found).toBe(true);
    expect(got[1]?.found).toBe(true);
    expect(got[2]?.found).toBe(false);

    // Virtual clock TTL expiry
    db.advanceTime(600);
    expect((await jobs.get(["job", "j3"])).found).toBe(false);
    expect((await jobs.count(["job"])).count).toBe(3);

    // DESC pagination
    const desc1 = await jobs.scan(["job"], { direction: "desc", limit: 2 });
    expect(desc1.entries.map((e) => e.key)).toEqual([
      ["job", "j4"],
      ["job", "j2"],
    ]);
    expect(desc1.cursor).not.toBeNull();
    const desc2 = await jobs.scan(desc1.cursor!, { limit: 2 });
    expect(desc2.entries.map((e) => e.key)).toEqual([["job", "j1"]]);
    expect(desc2.cursor).toBeNull();

    // batchRm (bare keys + CAS item)
    const rms = await jobs.batchRm([
      ["job", "j1"],
      { key: ["job", "j2"], options: { expected: { id: "j2", status: "wrong" } } },
    ]);
    expect(rms[0]?.deleted).toBe(true);
    expect(rms[1]?.deleted).toBe(false);

    // rmRange deletes remaining ["job", ...] without touching ["other", "o1"]
    const ranged = await jobs.rmRange(["job"]);
    expect(ranged).toEqual({ deleted: 2, hasMore: false });
    expect((await jobs.count(["job"])).count).toBe(0);
    expect((await jobs.get(["other", "o1"])).found).toBe(true);

    // dropTable wipes everything
    const dropped = await jobs.dropTable();
    expect(dropped).toEqual({ shardsDropped: 1, deletedRows: 1 });
    expect((await jobs.count([])).count).toBe(0);
  });

  test("enforces colocationDepth, atomic tx(), expectedVersion CAS, and live subscribe()", async () => {
    const db = createMemoryKeystone();
    const inbox = db.open("inbox", { colocationDepth: 2 });

    // Reopening with conflicting colocationDepth throws KeystoneColocationError.
    expect(() => db.open("inbox", { colocationDepth: 3 })).toThrow(KeystoneColocationError);

    const sub = inbox.subscribe(["acct", "a1"]);
    const res1 = await inbox.tx({
      checks: [{ key: ["acct", "a1", "head"], ifAbsent: true }],
      ops: [
        { op: "put", key: ["acct", "a1", "head"], value: { count: 1 } },
        { op: "put", key: ["acct", "a1", "msg", "1"], value: { body: "hi" } },
      ],
    });
    expect(res1.committed).toBe(true);

    // Conflicting expectedVersion returns 1-RTT conflict with current version.
    const res2 = await inbox.tx({
      checks: [
        {
          key: ["acct", "a1", "head"],
          expectedVersion: LamportVersion.parse(999),
        },
      ],
      ops: [{ op: "put", key: ["acct", "a1", "head"], value: { count: 2 } }],
    });
    expect(res2.committed).toBe(false);
    if (!res2.committed) {
      expect(res2.conflict.checkIndex).toBe(0);
      expect(res2.conflict.found).toBe(true);
      expect(res2.conflict.version).toBe(LamportVersion.parse(1));
    }

    // Receive live watch events
    const received: unknown[] = [];
    for await (const ev of sub) {
      received.push(ev.type === "resync_required" ? ev.type : ev.key);
      if (received.length === 2) break;
    }
    sub.close();
    expect(received).toEqual([
      ["acct", "a1", "head"],
      ["acct", "a1", "msg", "1"],
    ]);
  });
});

describe("KeystoneTypedTable & KeystoneReadCache batch/bulk support", () => {
  test("typedTable works with compile-time typing, custom codecs, and Standard Schema v1", async () => {
    const db = createMemoryKeystone();

    // 1. Compile-time typing without codec
    const plain = db.open("jobs").typed<JobRecord>();
    await plain.put(["j", "1"], { id: "1", status: "done", replay: undefined });
    const got1 = await plain.get(["j", "1"]);
    expect(got1.found).toBe(true);
    if (got1.found) {
      expect(got1.value.id).toBe("1");
      expect(got1.value.status).toBe("done");
    }

    // 2. Standard Schema v1 validation
    const jobSchema: StandardSchemaV1<JobRecord> = {
      "~standard": {
        version: 1,
        vendor: "test",
        validate(raw) {
          if (
            typeof raw === "object" &&
            raw !== null &&
            "id" in raw &&
            typeof raw.id === "string" &&
            "status" in raw &&
            (raw.status === "queued" || raw.status === "running" || raw.status === "done")
          ) {
            return { value: raw as JobRecord };
          }
          return { issues: [{ message: "invalid JobRecord" }] };
        },
      },
    };

    const rawTbl = db.open("validated-jobs");
    const validated = typedTable(rawTbl, jobSchema);
    await validated.batchPut([
      { key: ["j", "a"], value: { id: "a", status: "queued" } },
      { key: ["j", "b"], value: { id: "b", status: "done" } },
    ]);
    const scanned = await validated.scan(["j"]);
    expect(scanned.entries.map((e) => e.value.id)).toEqual(["a", "b"]);

    // Corrupt row in underlying table fails Standard Schema validation on read!
    await rawTbl.put(["j", "corrupt"], { bad: true } as JsonValue);
    let failed = false;
    try {
      await validated.get(["j", "corrupt"]);
    } catch (err) {
      failed = err instanceof TypeError && err.message.includes("invalid JobRecord");
    }
    expect(failed).toBe(true);
  });

  test("KeystoneReadCache accelerates batchGet and evicts on batchPut, batchRm, rmRange, dropTable", async () => {
    const db = createMemoryKeystone();
    const raw = db.open("cached");
    let backendBatchGets = 0;
    const origBatchGet = raw.batchGet.bind(raw);
    raw.batchGet = async (keys) => {
      backendBatchGets += 1;
      return origBatchGet(keys);
    };

    const cached = new KeystoneReadCache(raw, { ttlMs: 10_000 });
    await cached.batchPut([
      { key: ["k", "1"], value: { v: 1 } },
      { key: ["k", "2"], value: { v: 2 } },
      { key: ["k", "3"], value: { v: 3 } },
    ]);

    // First batchGet hits backend once and populates L1.
    const r1 = await cached.batchGet([
      ["k", "1"],
      ["k", "2"],
    ]);
    expect(r1.map((r) => (r.found ? r.value : null))).toEqual([{ v: 1 }, { v: 2 }]);
    expect(backendBatchGets).toBe(1);

    // Second batchGet for same keys is served 100% from L1 (0 backend calls!).
    const r2 = await cached.batchGet([
      ["k", "1"],
      ["k", "2"],
    ]);
    expect(r2.map((r) => (r.found ? r.value : null))).toEqual([{ v: 1 }, { v: 2 }]);
    expect(backendBatchGets).toBe(1);

    // batchRm evicts ["k", "1"] immediately.
    await cached.batchRm([["k", "1"]]);
    expect((await cached.get(["k", "1"])).found).toBe(false);

    // rmRange clears L1 so ["k", "2"] and ["k", "3"] immediately read as absent.
    const removed = await cached.rmRange(["k"]);
    expect(removed.deleted).toBe(2);
    expect((await cached.get(["k", "2"])).found).toBe(false);

    // dropTable clears L1 as well.
    await cached.put(["z", "1"], { v: 99 });
    expect((await cached.get(["z", "1"])).found).toBe(true);
    await cached.dropTable();
    expect((await cached.get(["z", "1"])).found).toBe(false);
  });
});
