import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { describe, expect, test } from "vitest";
import { createTrace } from "vitest-spock";
import { DurabilityShard, type DurabilityShardStorage } from "@keystonedb/server/core";

interface NodeShardHost {
  readonly db: DatabaseSync;
  readonly storage: DurabilityShardStorage;
  readonly alarmState: { scheduledAt: number | null; deleted: number };
  cloneTo(): NodeShardHost;
}

const SCHEMA_SQL = `
  CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY,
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
`;

const CLONE_TABLES = [
  "items",
  "durability_calls",
  "durability_memos",
  "durability_alarms",
  "durability_outbox",
  "durability_outbox_seq",
  "durability_shard_meta",
] as const;

function createNodeShardHost(): NodeShardHost {
  const db = new DatabaseSync(":memory:");
  db.exec(SCHEMA_SQL);
  let txDepth = 0;
  const alarmState = { scheduledAt: null as number | null, deleted: 0 };

  const storage: DurabilityShardStorage = {
    sql: {
      exec(query: string, ...bindings: unknown[]) {
        const stmt = db.prepare(query);
        const rows = stmt.all(...(bindings as SQLInputValue[])) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => {
            const first = rows[0];
            if (first === undefined) {
              throw new Error(`Expected one row for query: ${query}`);
            }
            return first;
          },
        };
      },
    },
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
    },
    async deleteAlarm() {
      alarmState.scheduledAt = null;
      alarmState.deleted += 1;
    },
  };

  return {
    db,
    storage,
    alarmState,
    cloneTo() {
      const target = createNodeShardHost();
      target.db.exec(`
        CREATE TABLE IF NOT EXISTS durability_shard_meta (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          owner_do_id TEXT NOT NULL,
          status TEXT NOT NULL CHECK (status IN ('active', 'splitting')),
          split_id TEXT,
          settled_split_id TEXT
        );
      `);
      for (const table of CLONE_TABLES) {
        const rows = db.prepare(`SELECT * FROM ${table}`).all() as Record<string, unknown>[];
        if (rows.length === 0) continue;
        target.db.exec(`DELETE FROM ${table}`);
        const cols = Object.keys(rows[0]!);
        const placeholders = cols.map(() => "?").join(", ");
        const insert = target.db.prepare(
          `INSERT INTO ${table} (${cols.join(", ")}) VALUES (${placeholders})`,
        );
        for (const row of rows) {
          insert.run(...cols.map((c) => row[c] as SQLInputValue));
        }
      }
      target.alarmState.scheduledAt = alarmState.scheduledAt;
      return target;
    },
  };
}

function makeShard(
  selfId: string,
  host: NodeShardHost,
  onAlarm?: () => void,
): DurabilityShard<number> {
  return new DurabilityShard<number>({
    selfId,
    storage: host.storage,
    scheduler: {
      alarm: async () => {
        onAlarm?.();
      },
    },
    now: () => 0,
    pruneUserData: ({ side, splitPoint, sql }) => {
      if (side === "left") {
        sql.exec("DELETE FROM items WHERE id >= ?", splitPoint);
      } else {
        sql.exec("DELETE FROM items WHERE id < ?", splitPoint);
      }
    },
    partition: {
      calls: (call, { splitPoint }) => {
        if (call.operation === "control") return "left";
        const key = (call.payload as { key: number }).key;
        return key >= splitPoint ? "right" : "left";
      },
      alarms: (_alarm, { side }) => (side === "left" ? { action: "keep" } : { action: "drop" }),
      outbox: (entry, { splitPoint }) => (Number(entry.entryKey) >= splitPoint ? "right" : "left"),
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

describe("spec/durability-shard.spock runtime trace conformance", () => {
  test("snapshot-clone split with early clone alarm, claimedByRight handoff, and post-prune alarm derivation conforms", async () => {
    const leftHost = createNodeShardHost();
    const left = makeShard("do-L", leftHost);

    const trace = createTrace({
      split_outbox_seq: 1,
      right_settled: false,
      _committed: false,
    });

    // 1. Seed user TTL rows: key 0 -> deadline 2, key 1 -> deadline 1
    leftHost.db.prepare("INSERT OR REPLACE INTO items (id, expires_at) VALUES (?, ?)").run(0, 2);
    trace.step("put_ttl", [0, 2], {});
    leftHost.db.prepare("INSERT OR REPLACE INTO items (id, expires_at) VALUES (?, ?)").run(1, 1);
    trace.step("put_ttl", [1, 1], {});

    // 2. Seed control call 0 and user-key call 1 (owned by key 1 -> moves to R) + memo
    leftHost.db
      .prepare(
        `INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel)
         VALUES ('0', 'control', '{}', 'pending', 0, 10, 'g0', 0, 'default')`,
      )
      .run();
    trace.step("enqueue_control_call", [0], {});

    leftHost.db
      .prepare(
        `INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel)
         VALUES ('1', 'user', '{"key":1}', 'pending', 0, 10, 'g1', 0, 'default')`,
      )
      .run();
    leftHost.db
      .prepare(
        `INSERT INTO durability_memos (owner, key, generation_id, memo_key, result)
         VALUES ('durability_calls', '1', 'g1', 'step1', '"ok"')`,
      )
      .run();
    trace.step("enqueue_user_call", [1, 1], {});

    // 3. Seed outbox row 0 for key 1 (version 1 -> next_version 2)
    leftHost.db
      .prepare(
        `INSERT INTO durability_outbox (id, channel, entry_key, version, payload, status, attempt, next_attempt_at, created_at, generation_id)
         VALUES ('0', 'default', '1', 1, '{}', 'pending', 0, 10, 0, 'og0')`,
      )
      .run();
    leftHost.db.prepare("UPDATE durability_outbox_seq SET next_version = 2 WHERE id = 1").run();
    trace.step("append_outbox", [0, 1], {});

    // 4. Begin split at mid = 1 + snapshot clone to R
    left.beginSplit("split-snap");
    trace.step("begin_split", [1], {});

    const rightHost = leftHost.cloneTo();
    let rightAlarmRuns = 0;
    const right = makeShard("do-R", rightHost, () => {
      rightAlarmRuns += 1;
    });
    expect(right.isUnsettledClone()).toBe(true);
    trace.step("snapshot_clone", [], {});

    // 5. Early physical alarm on unsettled R clone MUST be fenced!
    const ran = await right.alarm();
    expect(ran).toBe(false);
    expect(rightAlarmRuns).toBe(0);
    trace.step("early_right_alarm", [1], {});

    // 6. Settle R snapshot -> claims call 1 & outbox 0, derives reapTtl=1
    const settled = await right.settleRight({ splitId: "split-snap", splitPoint: 1 });
    expect(settled.settled).toBe(true);
    expect(settled.claimedByRight.callKeys).toEqual([{ channel: "default", id: "1" }]);
    expect(settled.claimedByRight.outboxIds).toEqual(["0"]);
    expect(
      rightHost.db
        .prepare("SELECT scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
        .get(),
    ).toEqual({ scheduled_at: 1 });
    trace.step("settle_right_snapshot", [], { right_settled: true });

    // 7. Commit L -> drops call 1 & outbox 0, keeps control call 0, derives reapTtl=2
    await left.commitLeft({
      splitId: "split-snap",
      splitPoint: 1,
      claimedByRight: settled.claimedByRight,
    });
    expect(
      leftHost.db
        .prepare("SELECT scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
        .get(),
    ).toEqual({ scheduled_at: 2 });
    expect(leftHost.db.prepare("SELECT id FROM durability_calls").all()).toEqual([{ id: "0" }]);
    expect(rightHost.db.prepare("SELECT id FROM durability_calls").all()).toEqual([{ id: "1" }]);
    trace.step("commit_left", [], { _committed: true });

    // 8. Execute surviving calls on each side cleanly without double-execution
    leftHost.db.prepare("DELETE FROM durability_calls WHERE id = '0'").run();
    trace.step("run_call_left", [0], {});

    rightHost.db.prepare("DELETE FROM durability_calls WHERE id = '1'").run();
    rightHost.db.prepare("DELETE FROM durability_memos WHERE key = '1'").run();
    trace.step("run_call_right", [1], {});

    await expect(trace).toConformTo("spec/durability-shard.spock", {
      model: "small",
      requireActions: [
        "put_ttl",
        "enqueue_control_call",
        "enqueue_user_call",
        "append_outbox",
        "begin_split",
        "snapshot_clone",
        "early_right_alarm",
        "settle_right_snapshot",
        "commit_left",
        "run_call_left",
        "run_call_right",
      ],
    });
  });

  test("abort_split followed by logical-copy split conforms to spec/durability-shard.spock", async () => {
    const leftHost = createNodeShardHost();
    const left = makeShard("do-L", leftHost);

    const trace = createTrace({
      split_outbox_seq: 1,
      right_settled: false,
      _committed: false,
    });

    leftHost.db.prepare("INSERT OR REPLACE INTO items (id, expires_at) VALUES (?, ?)").run(1, 2);
    trace.step("put_ttl", [1, 2], {});

    leftHost.db
      .prepare(
        `INSERT INTO durability_calls (id, operation, payload, status, attempt, next_attempt_at, generation_id, created_at, channel)
         VALUES ('0', 'user', '{"key":1}', 'pending', 0, 10, 'g0', 0, 'default')`,
      )
      .run();
    leftHost.db
      .prepare(
        `INSERT INTO durability_memos (owner, key, generation_id, memo_key, result)
         VALUES ('durability_calls', '0', 'g0', 'm', '"v"')`,
      )
      .run();
    trace.step("enqueue_user_call", [0, 1], {});

    // Begin and abort first split attempt cleanly
    left.beginSplit("split-abort");
    trace.step("begin_split", [1], {});
    left.abortSplit("split-abort");
    expect(left.meta().status).toBe("active");
    trace.step("abort_split", [], {});

    // Retry via logical-copy path (exportRightSlice -> importRightSlice -> commitLeft)
    left.beginSplit("split-logical");
    trace.step("begin_split", [1], {});

    const slice = left.exportRightSlice({ splitId: "split-logical", splitPoint: 1 });
    expect(slice.calls.map((c) => c.id)).toEqual(["0"]);

    const rightHost = createNodeShardHost();
    rightHost.db.prepare("INSERT INTO items (id, expires_at) VALUES (1, 2)").run();
    const right = makeShard("do-R", rightHost);
    const imported = await right.importRightSlice({
      splitId: "split-logical",
      splitPoint: 1,
      slice,
    });
    expect(imported.claimedByRight.callKeys).toEqual([{ channel: "default", id: "0" }]);
    expect(
      rightHost.db
        .prepare("SELECT scheduled_at FROM durability_alarms WHERE name = 'reapTtl'")
        .get(),
    ).toEqual({ scheduled_at: 2 });
    trace.step("logical_copy_to_right", [], { right_settled: true });

    await left.commitLeft({
      splitId: "split-logical",
      splitPoint: 1,
      claimedByRight: imported.claimedByRight,
    });
    expect(leftHost.db.prepare("SELECT id FROM durability_calls").all()).toEqual([]);
    expect(leftHost.db.prepare("SELECT name FROM durability_alarms").all()).toEqual([]);
    trace.step("commit_left", [], { _committed: true });

    await expect(trace).toConformTo("spec/durability-shard.spock", {
      model: "small",
      requireActions: [
        "put_ttl",
        "enqueue_user_call",
        "begin_split",
        "abort_split",
        "logical_copy_to_right",
        "commit_left",
      ],
    });
  });
});
