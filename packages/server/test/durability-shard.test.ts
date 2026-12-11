import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  DurabilityShard,
  type DurabilityShardSql,
  type DurabilityShardStorage,
} from "../src/durability-shard.js";

interface TestHost {
  readonly db: Database;
  readonly storage: DurabilityShardStorage;
  readonly alarmState: { scheduledAt: number | null; deleteCount: number; setCount: number };
  snapshot(): Uint8Array;
}

function createHost(snapshotBytes?: Uint8Array): TestHost {
  const db =
    snapshotBytes !== undefined ? Database.deserialize(snapshotBytes) : new Database(":memory:");
  const alarmState: { scheduledAt: number | null; deleteCount: number; setCount: number } = {
    scheduledAt: null,
    deleteCount: 0,
    setCount: 0,
  };
  let txDepth = 0;

  const sql: DurabilityShardSql = {
    exec(query: string, ...bindings: unknown[]) {
      const normalized = bindings.map((v) =>
        v === undefined ? null : v instanceof Uint8Array ? v : (v as string | number | null),
      );
      const trimmed = query.trim();
      if (/^(SELECT|PRAGMA|WITH)\b/i.test(trimmed) || /\bRETURNING\b/i.test(trimmed)) {
        const rows = db.query(query).all(...normalized) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) throw new Error(`Expected one row for: ${query}`);
            return first;
          },
        };
      }
      db.query(query).run(...normalized);
      return {
        toArray: () => [],
        one: () => {
          throw new Error(`No rows returned for: ${query}`);
        },
      };
    },
  };

  const storage: DurabilityShardStorage = {
    sql,
    transactionSync<T>(fn: () => T): T {
      if (txDepth > 0) return fn();
      txDepth += 1;
      db.exec("BEGIN IMMEDIATE");
      try {
        const result = fn();
        db.exec("COMMIT");
        return result;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      } finally {
        txDepth -= 1;
      }
    },
    async getAlarm() {
      return alarmState.scheduledAt;
    },
    async setAlarm(at: number | Date) {
      alarmState.scheduledAt = typeof at === "number" ? at : at.getTime();
      alarmState.setCount += 1;
    },
    async deleteAlarm() {
      alarmState.scheduledAt = null;
      alarmState.deleteCount += 1;
    },
  };

  return {
    db,
    storage,
    alarmState,
    snapshot: () => db.serialize(),
  };
}

// Mirrors real durability@^5.6.1 SQLite table schemas (calls, memos, alarms, outbox, socket_events).
function createDurabilitySchema(db: Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS items (
      id TEXT PRIMARY KEY,
      expires_at INTEGER
    );
    CREATE TABLE IF NOT EXISTS durability_calls (
      id TEXT NOT NULL,
      operation TEXT NOT NULL,
      payload TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('pending', 'completed', 'failed')),
      result TEXT,
      attempt INTEGER NOT NULL DEFAULT 0,
      next_attempt_at INTEGER NOT NULL,
      last_error TEXT,
      last_error_name TEXT,
      completed_at INTEGER,
      generation_id TEXT NOT NULL DEFAULT 'legacy',
      created_at INTEGER NOT NULL DEFAULT 0,
      channel TEXT NOT NULL DEFAULT 'default',
      PRIMARY KEY (channel, id)
    );
    CREATE TABLE IF NOT EXISTS durability_memos (
      owner TEXT NOT NULL,
      key TEXT NOT NULL,
      generation_id TEXT NOT NULL,
      memo_key TEXT NOT NULL,
      result TEXT NOT NULL,
      PRIMARY KEY (owner, key, generation_id, memo_key)
    );
    CREATE TABLE IF NOT EXISTS durability_alarms (
      name TEXT NOT NULL,
      generation_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('pending', 'failed')),
      scheduled_at INTEGER NOT NULL,
      next_attempt_at INTEGER NOT NULL,
      attempt INTEGER NOT NULL DEFAULT 0,
      last_error TEXT,
      last_error_name TEXT,
      created_at INTEGER NOT NULL DEFAULT 0,
      channel TEXT NOT NULL DEFAULT 'default',
      PRIMARY KEY (channel, name)
    );
    CREATE TABLE IF NOT EXISTS durability_outbox (
      id TEXT PRIMARY KEY,
      channel TEXT NOT NULL,
      entry_key TEXT NOT NULL,
      version INTEGER NOT NULL,
      payload TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('pending')),
      attempt INTEGER NOT NULL DEFAULT 0,
      next_attempt_at INTEGER NOT NULL,
      last_error TEXT,
      last_error_name TEXT,
      created_at INTEGER NOT NULL,
      generation_id TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS durability_outbox_seq (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      next_version INTEGER NOT NULL
    );
    INSERT OR IGNORE INTO durability_outbox_seq (id, next_version) VALUES (1, 1);
    CREATE TABLE IF NOT EXISTS durability_socket_events (
      channel TEXT NOT NULL DEFAULT 'default',
      seq INTEGER NOT NULL,
      name TEXT NOT NULL,
      payload TEXT NOT NULL,
      created_at INTEGER NOT NULL,
      PRIMARY KEY (channel, seq)
    );
  `);
}

function makeShard(
  selfId: string,
  host: TestHost,
  opts?: {
    readonly onSchedulerAlarm?: () => void;
    readonly asymmetricLeftBug?: boolean;
  },
): DurabilityShard<string> {
  return new DurabilityShard<string>({
    selfId,
    storage: host.storage,
    scheduler: {
      alarm: async () => {
        opts?.onSchedulerAlarm?.();
      },
    },
    now: () => 500,
    pruneUserData: ({ side, splitPoint, sql }) => {
      if (side === "left") {
        sql.exec("DELETE FROM items WHERE id >= ?", splitPoint);
      } else {
        sql.exec("DELETE FROM items WHERE id < ?", splitPoint);
      }
    },
    partition: {
      calls: (call, { side, phase, splitPoint, sql }) => {
        if (call.operation === "split") return "left";
        const payload = call.payload as { itemId?: string };
        const itemId = payload.itemId ?? "";
        if (opts?.asymmetricLeftBug === true && side === "left") {
          // Intentionally buggy boundary check (`<=` instead of `<`):
          // claimedByRight handoff must still prevent split-brain ownership!
          return itemId <= splitPoint ? "left" : "right";
        }
        if (phase === "settle") {
          // Query post-prune user SQLite table to decide ownership!
          const present = sql.exec("SELECT 1 FROM items WHERE id = ?", itemId).toArray().length > 0;
          if (present) return side;
        }
        return itemId >= splitPoint ? "right" : "left";
      },
      alarms: (alarm, { side }) => {
        if (alarm.name === "reapTtl") return { action: "keep" };
        return side === "left" ? { action: "keep" } : { action: "drop" };
      },
      outbox: (entry, { splitPoint }) => (entry.entryKey >= splitPoint ? "right" : "left"),
      socketEvents: (ev, { splitPoint }) => {
        const payload = ev.payload as { itemId?: string };
        return (payload.itemId ?? "") >= splitPoint ? "right" : "left";
      },
    },
    reconcileAlarms: ({ sql }) => {
      const row = sql
        .exec("SELECT MIN(expires_at) AS next_at FROM items WHERE expires_at IS NOT NULL")
        .one();
      const nextAt = typeof row["next_at"] === "number" ? row["next_at"] : null;
      return [{ name: "reapTtl", at: nextAt }];
    },
  });
}

describe("DurabilityShard prototype", () => {
  test("zero-race owner_do_id fence blocks early alarm on unsettled SQLite snapshot clone", async () => {
    const leftHost = createHost();
    createDurabilitySchema(leftHost.db);
    const leftShard = makeShard("do-L", leftHost);

    leftHost.db
      .query(
        `INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel)
         VALUES ('split-0', 'split', '{}', 'pending', 0, 1000, 'gen-0', 500, 'default')`,
      )
      .run();
    leftShard.beginSplit("split-1");

    // Verbatim SQLite clone to R with inherited physical alarm still armed
    const rightHost = createHost(leftHost.snapshot());
    rightHost.alarmState.scheduledAt = 1000;
    let rightAlarmExecuted = 0;
    const rightShard = makeShard("do-R", rightHost, {
      onSchedulerAlarm: () => {
        rightAlarmExecuted += 1;
      },
    });

    // Byte-0 detection BEFORE settleRight() runs!
    expect(rightShard.isUnsettledClone()).toBe(true);
    const ran = await rightShard.alarm();
    expect(ran).toBe(false);
    expect(rightAlarmExecuted).toBe(0);
    expect(rightHost.alarmState.scheduledAt).toBeNull();
    expect(rightHost.alarmState.deleteCount).toBe(1);

    // After settleRight(), ownership flips to do-R and alarm() works normally
    const settled = await rightShard.settleRight({ splitId: "split-1", splitPoint: "m" });
    expect(settled.settled).toBe(true);
    expect(rightShard.isUnsettledClone()).toBe(false);
    expect(await rightShard.alarm()).toBe(true);
    expect(rightAlarmExecuted).toBe(1);
  });

  test("snapshot-clone split partitions calls, cascading memos, outbox, socket events, and re-derives TTL alarms from post-prune SQLite", async () => {
    const leftHost = createHost();
    createDurabilitySchema(leftHost.db);
    const leftShard = makeShard("do-L", leftHost);

    // Seed user items: left has a(1000), b(null); right has m(5000), z(3000)
    leftHost.db.exec(`
      INSERT INTO items (id, expires_at) VALUES ('a', 1000), ('b', NULL), ('m', 5000), ('z', 3000);
      INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel) VALUES
        ('split-0', 'split', '{}', 'pending', 0, 900, 'g-split', 500, 'default'),
        ('job-a', 'syncItem', '{"itemId":"a"}', 'pending', 0, 2000, 'g-a', 500, 'default'),
        ('job-z', 'syncItem', '{"itemId":"z"}', 'pending', 0, 4000, 'g-z', 500, 'custom');
      INSERT INTO durability_memos (owner, key, generation_id, memo_key, result) VALUES
        ('durability_calls', 'job-a', 'g-a', 'step1', '"ok-a"'),
        ('["durability_calls","custom"]', 'job-z', 'g-z', 'step1', '"ok-z"');
      INSERT INTO durability_alarms (name, channel, generation_id, status, scheduled_at, next_attempt_at, attempt, created_at) VALUES
        ('reapTtl', 'default', 'g-ttl', 'pending', 1000, 1000, 0, 500),
        ('heartbeat', 'default', 'g-hb', 'pending', 6000, 6000, 0, 500);
      INSERT INTO durability_outbox (id, channel, entry_key, version, payload, status, attempt, next_attempt_at, created_at, generation_id) VALUES
        ('ob-a', 'default', 'a', 1, '{}', 'pending', 0, 2500, 500, 'og-a'),
        ('ob-z', 'default', 'z', 2, '{}', 'pending', 0, 3500, 500, 'og-z');
      UPDATE durability_outbox_seq SET next_version = 10 WHERE id = 1;
      INSERT INTO durability_socket_events (channel, seq, name, payload, created_at) VALUES
        ('default', 1, 'put', '{"itemId":"a"}', 500),
        ('default', 2, 'put', '{"itemId":"z"}', 500);
    `);

    leftShard.beginSplit("split-m");
    const rightHost = createHost(leftHost.snapshot());
    const rightShard = makeShard("do-R", rightHost);

    // Phase 2: settleRight on R (plus idempotent retry check!)
    const settled = await rightShard.settleRight({ splitId: "split-m", splitPoint: "m" });
    expect(settled.settled).toBe(true);
    expect(settled.alreadySettled).toBe(false);
    expect(settled.claimedByRight.callKeys).toEqual([{ channel: "custom", id: "job-z" }]);
    expect(settled.claimedByRight.outboxIds).toEqual(["ob-z"]);
    // R's earliest surviving alarm: reapTtl re-derived to min(5000, 3000) = 3000 (NOT 1000!)
    expect(settled.nextAlarmAt).toBe(3000);
    expect(rightHost.alarmState.scheduledAt).toBe(3000);

    // Retry settleRight is idempotent
    const retry = await rightShard.settleRight({ splitId: "split-m", splitPoint: "m" });
    expect(retry.alreadySettled).toBe(true);
    expect(retry.claimedByRight.callKeys).toEqual([{ channel: "custom", id: "job-z" }]);

    // Phase 3: commitLeft on L
    const committed = await leftShard.commitLeft({
      splitId: "split-m",
      splitPoint: "m",
      claimedByRight: settled.claimedByRight,
    });
    expect(committed.committed).toBe(true);
    // L still has split-0 at 900 < reapTtl at 1000
    expect(committed.nextAlarmAt).toBe(900);

    // Verify exact non-overlapping partitioning on L vs R
    const leftCalls = leftHost.db.query("SELECT id FROM durability_calls ORDER BY id").all();
    const rightCalls = rightHost.db.query("SELECT id FROM durability_calls ORDER BY id").all();
    expect(leftCalls).toEqual([{ id: "job-a" }, { id: "split-0" }]);
    expect(rightCalls).toEqual([{ id: "job-z" }]);

    // Memos followed their owning calls across default AND custom channels!
    const leftMemos = leftHost.db.query("SELECT key FROM durability_memos ORDER BY key").all();
    const rightMemos = rightHost.db.query("SELECT key FROM durability_memos ORDER BY key").all();
    expect(leftMemos).toEqual([{ key: "job-a" }]);
    expect(rightMemos).toEqual([{ key: "job-z" }]);

    // Alarms: R got reapTtl=3000 (dropped heartbeat); L kept heartbeat + reapTtl=1000
    const leftAlarms = leftHost.db
      .query("SELECT name, scheduled_at FROM durability_alarms ORDER BY name")
      .all();
    const rightAlarms = rightHost.db
      .query("SELECT name, scheduled_at FROM durability_alarms ORDER BY name")
      .all();
    expect(leftAlarms).toEqual([
      { name: "heartbeat", scheduled_at: 6000 },
      { name: "reapTtl", scheduled_at: 1000 },
    ]);
    expect(rightAlarms).toEqual([{ name: "reapTtl", scheduled_at: 3000 }]);

    // Outbox partitioned cleanly & sequence preserved monotonically on R
    expect(leftHost.db.query("SELECT id FROM durability_outbox").all()).toEqual([{ id: "ob-a" }]);
    expect(rightHost.db.query("SELECT id FROM durability_outbox").all()).toEqual([{ id: "ob-z" }]);
    expect(rightHost.db.query("SELECT next_version FROM durability_outbox_seq").get()).toEqual({
      next_version: 10,
    });

    // Socket events partitioned cleanly
    expect(leftHost.db.query("SELECT seq FROM durability_socket_events").all()).toEqual([
      { seq: 1 },
    ]);
    expect(rightHost.db.query("SELECT seq FROM durability_socket_events").all()).toEqual([
      { seq: 2 },
    ]);
  });

  test("claimedByRight handoff prevents split-brain even when Left has an asymmetric boundary closure", async () => {
    const leftHost = createHost();
    createDurabilitySchema(leftHost.db);
    // Deliberately install asymmetric closure on Left (`itemId <= splitPoint`)
    const leftShard = makeShard("do-L", leftHost, { asymmetricLeftBug: true });

    leftHost.db.exec(`
      INSERT INTO items (id, expires_at) VALUES ('a', NULL), ('m', NULL);
      INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel) VALUES
        ('job-boundary', 'syncItem', '{"itemId":"m"}', 'pending', 0, 2000, 'g-m', 500, 'default');
      INSERT INTO durability_memos (owner, key, generation_id, memo_key, result) VALUES
        ('durability_calls', 'job-boundary', 'g-m', 's1', '"done"');
    `);

    leftShard.beginSplit("split-boundary");
    const rightHost = createHost(leftHost.snapshot());
    const rightShard = makeShard("do-R", rightHost);

    const settled = await rightShard.settleRight({ splitId: "split-boundary", splitPoint: "m" });
    expect(settled.claimedByRight.callKeys).toEqual([{ channel: "default", id: "job-boundary" }]);

    await leftShard.commitLeft({
      splitId: "split-boundary",
      splitPoint: "m",
      claimedByRight: settled.claimedByRight,
    });

    // R owns job-boundary + memo; L deleted BOTH despite its buggy closure!
    expect(rightHost.db.query("SELECT id FROM durability_calls").all()).toEqual([
      { id: "job-boundary" },
    ]);
    expect(leftHost.db.query("SELECT id FROM durability_calls").all()).toEqual([]);
    expect(leftHost.db.query("SELECT key FROM durability_memos").all()).toEqual([]);
  });

  test("cancels stale reapTtl & physical alarm on Left when all TTL rows move to Right", async () => {
    const leftHost = createHost();
    createDurabilitySchema(leftHost.db);
    const leftShard = makeShard("do-L", leftHost);

    leftHost.db.exec(`
      INSERT INTO items (id, expires_at) VALUES ('a', NULL), ('z', 3000);
      INSERT INTO durability_alarms (name, channel, generation_id, status, scheduled_at, next_attempt_at, attempt, created_at) VALUES
        ('reapTtl', 'default', 'g-ttl', 'pending', 3000, 3000, 0, 500);
    `);
    leftHost.alarmState.scheduledAt = 3000;

    leftShard.beginSplit("split-ttl-move");
    const rightHost = createHost(leftHost.snapshot());
    const rightShard = makeShard("do-R", rightHost);

    const settled = await rightShard.settleRight({ splitId: "split-ttl-move", splitPoint: "m" });
    expect(settled.nextAlarmAt).toBe(3000);
    expect(rightHost.alarmState.scheduledAt).toBe(3000);

    const committed = await leftShard.commitLeft({
      splitId: "split-ttl-move",
      splitPoint: "m",
      claimedByRight: settled.claimedByRight,
    });
    // Left has ZERO remaining TTL rows -> reapTtl row AND physical alarm are BOTH cleared!
    expect(committed.nextAlarmAt).toBeNull();
    expect(leftHost.alarmState.scheduledAt).toBeNull();
    expect(leftHost.db.query("SELECT name FROM durability_alarms").all()).toEqual([]);
  });

  test("logical-copy path (exportRightSlice -> importRightSlice -> commitLeft) matches snapshot semantics", async () => {
    const leftHost = createHost();
    createDurabilitySchema(leftHost.db);
    const leftShard = makeShard("do-L", leftHost);

    leftHost.db.exec(`
      INSERT INTO items (id, expires_at) VALUES ('a', 1500), ('z', 4500);
      INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel) VALUES
        ('job-a', 'syncItem', '{"itemId":"a"}', 'pending', 0, 2000, 'g-a', 500, 'default'),
        ('job-z', 'syncItem', '{"itemId":"z"}', 'pending', 0, 4000, 'g-z', 500, 'default');
      INSERT INTO durability_memos (owner, key, generation_id, memo_key, result) VALUES
        ('durability_calls', 'job-a', 'g-a', 'm1', '"a"'),
        ('durability_calls', 'job-z', 'g-z', 'm1', '"z"');
      INSERT INTO durability_outbox (id, channel, entry_key, version, payload, status, attempt, next_attempt_at, created_at, generation_id) VALUES
        ('ob-z', 'default', 'z', 4, '{}', 'pending', 0, 4200, 500, 'og-z');
      UPDATE durability_outbox_seq SET next_version = 12 WHERE id = 1;
    `);

    leftShard.beginSplit("split-logical");
    const slice = leftShard.exportRightSlice({ splitId: "split-logical", splitPoint: "m" });
    expect(slice.calls.map((c) => c.id)).toEqual(["job-z"]);
    expect(slice.memos.map((m) => m.key)).toEqual(["job-z"]);
    expect(slice.outbox.map((o) => o.id)).toEqual(["ob-z"]);
    expect(slice.outboxNextVersion).toBe(12);

    // Fresh R DO receives user rows + Durability slice
    const rightHost = createHost();
    createDurabilitySchema(rightHost.db);
    rightHost.db.exec("INSERT INTO items (id, expires_at) VALUES ('z', 4500)");
    const rightShard = makeShard("do-R", rightHost);

    const imported = await rightShard.importRightSlice({
      splitId: "split-logical",
      splitPoint: "m",
      slice,
    });
    expect(imported.settled).toBe(true);
    expect(imported.claimedByRight.callKeys).toEqual([{ channel: "default", id: "job-z" }]);
    expect(imported.claimedByRight.outboxIds).toEqual(["ob-z"]);
    // Earliest on R: job-z at 4000 (< reapTtl at 4500)
    expect(imported.nextAlarmAt).toBe(4000);
    expect(rightHost.db.query("SELECT name, scheduled_at FROM durability_alarms").all()).toEqual([
      { name: "reapTtl", scheduled_at: 4500 },
    ]);
    expect(rightHost.db.query("SELECT next_version FROM durability_outbox_seq").get()).toEqual({
      next_version: 12,
    });

    // Commit cutover on L
    const committed = await leftShard.commitLeft({
      splitId: "split-logical",
      splitPoint: "m",
      claimedByRight: imported.claimedByRight,
    });
    expect(committed.nextAlarmAt).toBe(1500);
    expect(leftHost.db.query("SELECT id FROM durability_calls").all()).toEqual([{ id: "job-a" }]);
    expect(leftHost.db.query("SELECT key FROM durability_memos").all()).toEqual([{ key: "job-a" }]);
    expect(leftHost.db.query("SELECT id FROM durability_outbox").all()).toEqual([]);
  });
});
