import { DatabaseSync } from "node:sqlite";
import type { KeystoneSqlStorage, KeystoneTransactionHost, SqlValue } from "@keystonedb/shared";

export function createNodeSqliteHost(): { sql: KeystoneSqlStorage; tx: KeystoneTransactionHost } {
  const db = new DatabaseSync(":memory:");
  let txDepth = 0;

  const sql: KeystoneSqlStorage = {
    exec(query: string, ...bindings: SqlValue[]) {
      const stmt = db.prepare(query);
      const normalized = bindings.map((value) =>
        value instanceof ArrayBuffer ? new Uint8Array(value) : value,
      );
      const rows = stmt.all(...normalized) as Record<string, unknown>[];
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
  };

  const tx: KeystoneTransactionHost = {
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
  };

  return { sql, tx };
}
