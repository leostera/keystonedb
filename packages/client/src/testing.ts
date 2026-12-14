// Official in-memory KeystoneDB test double (`keystonedb/testing`).
//
// Zero native dependencies (runs identically in Node, Bun, Vitest, and Workers) while using the
// exact same `@keystonedb/shared` tuple ordering, canonical JSON validation (`EncodedValue`),
// `ScanCursor` pagination, lazy TTL expiry, per-row Lamport versions, and `colocationDepth`
// enforcement as production `KeystoneShardCore`.

import {
  ColocationDepth,
  Cursor,
  DEFAULT_MAX_TX_CHECKS,
  DEFAULT_MAX_TX_OPS,
  EncodedValue,
  KeystoneColocationError,
  KeystoneInvalidScanLimitError,
  LamportVersion,
  OrderedTerm,
  ScanCursor,
  ScanCursorToken,
  TableName,
  type JsonValue,
  type ScanDirection,
  type TupleKey,
  type WatchEvent,
} from "@keystonedb/shared";
import type {
  BatchPutItem,
  BatchRmItem,
  CountResult,
  DropTableResult,
  GetResult,
  PutOptions,
  PutResult,
  RmOptions,
  RmRangeOptions,
  RmRangeResult,
  RmResult,
  TxCheck,
  TxOp,
  TxRequest,
  TxResult,
} from "./client.js";
import { typedTable, type KeystoneTypedSchema, type KeystoneTypedTable } from "./typed-table.js";
import { resolvePrefixBounds } from "./watch.js";

export interface MemoryKeystoneOptions {
  /** Optional clock provider (defaults to `Date.now`). */
  readonly now?: () => number;
}

export interface MemoryOpenTableOptions {
  readonly colocationDepth?: ColocationDepth | number;
  readonly defaultScanLimit?: number;
}

export interface MemoryScanItem {
  readonly key: TupleKey;
  readonly value: JsonValue;
}

export interface MemoryScanOptions {
  readonly limit?: number;
  readonly direction?: ScanDirection;
}

export interface MemoryScanResult {
  readonly entries: readonly MemoryScanItem[];
  readonly cursor: ScanCursorToken | null;
}

interface StoredRow {
  readonly key: OrderedTerm;
  readonly keyHex: string;
  readonly value: EncodedValue;
  readonly version: LamportVersion;
  readonly expiresAtMs: number | null;
}

interface MemoryWatcher {
  readonly prefixHex: string;
  readonly endHex: string | null;
  readonly queue: WatchEvent[];
  readonly waiters: Array<(res: IteratorResult<WatchEvent>) => void>;
  closed: boolean;
}

function formatKeyContext(tableName: string, key: OrderedTerm): string {
  try {
    const tuple = key.decode();
    return `${tableName}${JSON.stringify(tuple, (_k, v: unknown) =>
      typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `Uint8Array(${v.byteLength})` : v,
    )}`;
  } catch {
    return `${tableName}[key]`;
  }
}

export class MemoryKeystoneTable {
  readonly name: TableName;
  private colocationDepthValue: ColocationDepth | null;
  private readonly defaultScanLimit: number;
  private readonly getNow: () => number;
  private readonly rows = new Map<string, StoredRow>();
  private readonly watchers = new Set<MemoryWatcher>();
  private versionClock: LamportVersion = LamportVersion.ZERO;

  constructor(
    name: TableName | string,
    options: MemoryOpenTableOptions = {},
    getNow: () => number = Date.now,
  ) {
    this.name = TableName.parse(name);
    this.colocationDepthValue = ColocationDepth.parseNullable(options.colocationDepth);
    this.defaultScanLimit = options.defaultScanLimit ?? 100;
    this.getNow = getNow;
  }

  get colocationDepth(): ColocationDepth | null {
    return this.colocationDepthValue;
  }

  assertColocationDepth(requested?: ColocationDepth | number): void {
    const parsed = ColocationDepth.parseNullable(requested);
    if (parsed === null) return;
    if (this.colocationDepthValue === null) {
      this.colocationDepthValue = parsed;
      return;
    }
    if (this.colocationDepthValue !== parsed) {
      throw new KeystoneColocationError(
        `Table "${this.name}" has immutable colocationDepth=${this.colocationDepthValue}, cannot open with colocationDepth=${parsed}`,
      );
    }
  }

  typed<T>(schema?: KeystoneTypedSchema<T>): KeystoneTypedTable<T, ScanCursorToken | null> {
    return typedTable<T, ScanCursorToken | null>(this, schema);
  }

  private getLiveRow(keyHex: string, nowMs: number): StoredRow | null {
    const row = this.rows.get(keyHex);
    if (row === undefined) return null;
    if (row.expiresAtMs !== null && row.expiresAtMs <= nowMs) {
      return null;
    }
    return row;
  }

  private emitWatch(event: WatchEvent): void {
    if (this.watchers.size === 0 || event.type === "resync_required") return;
    const keyHex = event.keyTerm.toHex();
    for (const watcher of this.watchers) {
      if (watcher.closed) continue;
      if (keyHex < watcher.prefixHex) continue;
      if (watcher.endHex !== null && keyHex >= watcher.endHex) continue;
      const waiter = watcher.waiters.shift();
      if (waiter !== undefined) {
        waiter({ value: event, done: false });
      } else {
        watcher.queue.push(event);
      }
    }
  }

  private resolveExpiresAt(
    options: { readonly ttlMs?: number; readonly expiresAtMs?: number } | undefined,
    opName: string,
    nowMs: number,
  ): number | null {
    if (options?.ttlMs !== undefined && options.expiresAtMs !== undefined) {
      throw new RangeError(`${opName}() options cannot specify both ttlMs and expiresAtMs`);
    }
    if (options?.ttlMs !== undefined) {
      if (!Number.isFinite(options.ttlMs) || options.ttlMs <= 0) {
        throw new RangeError(
          `${opName}() ttlMs must be a positive finite number, got ${options.ttlMs}`,
        );
      }
      return Math.ceil(nowMs + options.ttlMs);
    }
    if (options?.expiresAtMs !== undefined) {
      if (!Number.isFinite(options.expiresAtMs) || options.expiresAtMs <= 0) {
        throw new RangeError(
          `${opName}() expiresAtMs must be a positive finite timestamp, got ${options.expiresAtMs}`,
        );
      }
      return Math.floor(options.expiresAtMs);
    }
    return null;
  }

  private assertFitsColocation(term: OrderedTerm, opName: string): void {
    if (
      this.colocationDepthValue !== null &&
      term.prefixOfDepth(this.colocationDepthValue) === null
    ) {
      throw new KeystoneColocationError(
        `${opName}() key must have at least ${this.colocationDepthValue} tuple elements (colocationDepth=${this.colocationDepthValue})`,
      );
    }
  }

  async get(key: TupleKey | OrderedTerm): Promise<GetResult> {
    const term = OrderedTerm.from(key);
    const live = this.getLiveRow(term.toHex(), this.getNow());
    if (live === null) {
      return { found: false, value: undefined };
    }
    return {
      found: true,
      value: live.value.decode(),
      version: live.version,
      ...(live.expiresAtMs !== null ? { expiresAtMs: live.expiresAtMs } : {}),
    };
  }

  async batchGet(keys: readonly (TupleKey | OrderedTerm)[]): Promise<readonly GetResult[]> {
    const out: GetResult[] = [];
    for (const key of keys) {
      out.push(await this.get(key));
    }
    return out;
  }

  async put(
    key: TupleKey | OrderedTerm,
    value: JsonValue,
    options?: PutOptions,
  ): Promise<PutResult> {
    if (options?.ifAbsent === true && options.expected !== undefined) {
      throw new RangeError("put() options cannot specify both ifAbsent and expected");
    }
    if (options?.ifAbsent === true && options.expectedVersion !== undefined) {
      throw new RangeError("put() options cannot specify both ifAbsent and expectedVersion");
    }
    const parsedExpectedVersion =
      options?.expectedVersion !== undefined
        ? LamportVersion.parse(options.expectedVersion)
        : undefined;
    const nowMs = this.getNow();
    const expiresAtMs = this.resolveExpiresAt(options, "put", nowMs);
    const term = OrderedTerm.from(key);
    this.assertFitsColocation(term, "put");

    const ctx = formatKeyContext(this.name, term);
    const encodedValue = EncodedValue.encode(value, ctx);
    const expectedEncoded =
      options?.expected !== undefined ? EncodedValue.encode(options.expected, ctx) : undefined;
    const keyHex = term.toHex();
    const live = this.getLiveRow(keyHex, nowMs);

    if (options?.ifAbsent === true && live !== null) {
      return {
        swapped: false,
        value: live.value.decode(),
        previous: live.value.decode(),
        version: live.version,
      };
    }
    if (expectedEncoded !== undefined) {
      if (live === null || !live.value.equals(expectedEncoded)) {
        return {
          swapped: false,
          value: live !== null ? live.value.decode() : undefined,
          previous: live !== null ? live.value.decode() : undefined,
          ...(live !== null ? { version: live.version } : {}),
        };
      }
    }
    if (parsedExpectedVersion !== undefined) {
      if (live === null || live.version !== parsedExpectedVersion) {
        return {
          swapped: false,
          value: live !== null ? live.value.decode() : undefined,
          previous: live !== null ? live.value.decode() : undefined,
          ...(live !== null ? { version: live.version } : {}),
        };
      }
    }

    const nextVersion = LamportVersion.next(this.versionClock);
    this.versionClock = nextVersion;
    this.rows.set(keyHex, {
      key: term,
      keyHex,
      value: encodedValue,
      version: nextVersion,
      expiresAtMs,
    });
    const decodedVal = encodedValue.decode();
    this.emitWatch({
      type: "put",
      key: term.decode(),
      keyTerm: term,
      value: decodedVal,
      version: nextVersion,
      ...(expiresAtMs !== null ? { expiresAtMs } : {}),
    });

    return {
      swapped: true,
      value: decodedVal,
      previous: live !== null ? live.value.decode() : undefined,
      version: nextVersion,
      ...(expiresAtMs !== null ? { expiresAtMs } : {}),
    };
  }

  async batchPut(items: readonly BatchPutItem[]): Promise<readonly PutResult[]> {
    const out: PutResult[] = [];
    for (const item of items) {
      out.push(await this.put(item.key, item.value, item.options));
    }
    return out;
  }

  async rm(key: TupleKey | OrderedTerm, options?: RmOptions): Promise<RmResult> {
    if (options?.ifExists === true && options.expected !== undefined) {
      throw new RangeError("rm() options cannot specify both ifExists and expected");
    }
    if (options?.ifExists === true && options.expectedVersion !== undefined) {
      throw new RangeError("rm() options cannot specify both ifExists and expectedVersion");
    }
    const parsedExpectedVersion =
      options?.expectedVersion !== undefined
        ? LamportVersion.parse(options.expectedVersion)
        : undefined;
    const term = OrderedTerm.from(key);
    const keyHex = term.toHex();
    const nowMs = this.getNow();
    const live = this.getLiveRow(keyHex, nowMs);
    if (live === null) {
      return { deleted: false, previous: undefined };
    }
    if (options?.expected !== undefined) {
      const exp = EncodedValue.encode(options.expected, formatKeyContext(this.name, term));
      if (!live.value.equals(exp)) {
        return { deleted: false, previous: live.value.decode(), version: live.version };
      }
    }
    if (parsedExpectedVersion !== undefined && live.version !== parsedExpectedVersion) {
      return { deleted: false, previous: live.value.decode(), version: live.version };
    }
    const nextVersion = LamportVersion.next(this.versionClock);
    this.versionClock = nextVersion;
    this.rows.delete(keyHex);
    this.emitWatch({
      type: "rm",
      key: term.decode(),
      keyTerm: term,
      value: undefined,
      version: nextVersion,
    });
    return { deleted: true, previous: live.value.decode(), version: nextVersion };
  }

  async batchRm(
    items: readonly (BatchRmItem | TupleKey | OrderedTerm)[],
  ): Promise<readonly RmResult[]> {
    const out: RmResult[] = [];
    for (const raw of items) {
      if (Array.isArray(raw) || raw instanceof OrderedTerm) {
        out.push(await this.rm(raw));
      } else {
        const obj = raw as BatchRmItem;
        out.push(await this.rm(obj.key, obj.options));
      }
    }
    return out;
  }

  async rmRange(
    prefix: TupleKey | OrderedTerm,
    options: RmRangeOptions = {},
  ): Promise<RmRangeResult> {
    if (
      options.limit !== undefined &&
      (!Number.isSafeInteger(options.limit) || options.limit <= 0)
    ) {
      throw new KeystoneInvalidScanLimitError(options.limit);
    }
    const range = Cursor.prefixRange(prefix);
    const startHex = range.start.toHex();
    const endHex = range.end !== null ? range.end.toHex() : null;
    const nowMs = this.getNow();
    const maxDelete = options.limit ?? Number.POSITIVE_INFINITY;

    const matching = Array.from(this.rows.values())
      .filter((r) => r.keyHex >= startHex && (endHex === null || r.keyHex < endHex))
      .sort((a, b) => (a.keyHex < b.keyHex ? -1 : a.keyHex > b.keyHex ? 1 : 0));

    let deleted = 0;
    let hasMore = false;
    for (const row of matching) {
      const isExpired = row.expiresAtMs !== null && row.expiresAtMs <= nowMs;
      if (!isExpired && deleted >= maxDelete) {
        hasMore = true;
        break;
      }
      this.rows.delete(row.keyHex);
      if (!isExpired) {
        deleted += 1;
        const nextVersion = LamportVersion.next(this.versionClock);
        this.versionClock = nextVersion;
        this.emitWatch({
          type: "rm",
          key: row.key.decode(),
          keyTerm: row.key,
          value: undefined,
          version: nextVersion,
        });
      }
    }
    return { deleted, hasMore };
  }

  async dropTable(): Promise<DropTableResult> {
    const nowMs = this.getNow();
    let deletedRows = 0;
    for (const row of this.rows.values()) {
      if (row.expiresAtMs === null || row.expiresAtMs > nowMs) {
        deletedRows += 1;
      }
    }
    this.rows.clear();
    this.colocationDepthValue = null;
    return { shardsDropped: 1, deletedRows };
  }

  async count(prefix: TupleKey | OrderedTerm): Promise<CountResult> {
    const range = Cursor.prefixRange(prefix);
    const startHex = range.start.toHex();
    const endHex = range.end !== null ? range.end.toHex() : null;
    const nowMs = this.getNow();
    let count = 0;
    for (const row of this.rows.values()) {
      if (row.keyHex < startHex) continue;
      if (endHex !== null && row.keyHex >= endHex) continue;
      if (row.expiresAtMs !== null && row.expiresAtMs <= nowMs) continue;
      count += 1;
    }
    return { count };
  }

  async scan(
    target: TupleKey | ScanCursorToken | ScanCursor | string,
    options: MemoryScanOptions = {},
  ): Promise<MemoryScanResult> {
    const limit = options.limit ?? this.defaultScanLimit;
    if (!Number.isSafeInteger(limit) || limit <= 0) {
      throw new KeystoneInvalidScanLimitError(limit);
    }

    let startCursor: Cursor;
    let endCursor: Cursor | null;
    let direction: ScanDirection;

    if (typeof target === "string" || target instanceof ScanCursor) {
      const parsed =
        typeof target === "string" ? ScanCursor.fromBase64(ScanCursorToken.parse(target)) : target;
      if (options.direction !== undefined && options.direction !== parsed.direction) {
        throw new RangeError(
          `scan() direction (${options.direction}) does not match cursor direction (${parsed.direction})`,
        );
      }
      startCursor = parsed.start;
      endCursor = parsed.end;
      direction = parsed.direction;
    } else {
      const range = Cursor.prefixRange(target);
      startCursor = range.start;
      endCursor = range.end;
      direction = options.direction ?? "asc";
    }

    const startHex = startCursor.toHex();
    const endHex = endCursor !== null ? endCursor.toHex() : null;
    const nowMs = this.getNow();

    const matching = Array.from(this.rows.values())
      .filter((r) => {
        if (r.expiresAtMs !== null && r.expiresAtMs <= nowMs) return false;
        if (r.keyHex < startHex) return false;
        if (endHex !== null && r.keyHex >= endHex) return false;
        return true;
      })
      .sort((a, b) =>
        direction === "asc"
          ? a.keyHex < b.keyHex
            ? -1
            : a.keyHex > b.keyHex
              ? 1
              : 0
          : a.keyHex > b.keyHex
            ? -1
            : a.keyHex < b.keyHex
              ? 1
              : 0,
      );

    const page = matching.slice(0, limit);
    const hasMore = matching.length > limit;
    const last = page[page.length - 1];

    let nextCursor: ScanCursorToken | null = null;
    if (hasMore && last !== undefined) {
      if (direction === "asc") {
        nextCursor = ScanCursor.create(last.key.strictlyAfter(), endCursor, "asc").toBase64();
      } else {
        const nextEnd = Cursor.at(last.key);
        if (nextEnd.gt(startCursor)) {
          nextCursor = ScanCursor.create(startCursor, nextEnd, "desc").toBase64();
        }
      }
    }

    return {
      entries: page.map((r) => ({ key: r.key.decode(), value: r.value.decode() })),
      cursor: nextCursor,
    };
  }

  async tx(request: TxRequest): Promise<TxResult> {
    if (this.colocationDepthValue === null) {
      throw new KeystoneColocationError(
        `tx() requires a table configured with colocationDepth >= 1`,
      );
    }
    const checks: readonly TxCheck[] = request.checks ?? [];
    const ops: readonly TxOp[] = request.ops;
    if (checks.length > DEFAULT_MAX_TX_CHECKS) {
      throw new KeystoneColocationError(
        `tx() exceeded max checks (${checks.length} > ${DEFAULT_MAX_TX_CHECKS})`,
      );
    }
    if (ops.length > DEFAULT_MAX_TX_OPS) {
      throw new KeystoneColocationError(
        `tx() exceeded max ops (${ops.length} > ${DEFAULT_MAX_TX_OPS})`,
      );
    }
    const depth = this.colocationDepthValue;

    let groupTerm: OrderedTerm | null =
      request.group !== undefined ? OrderedTerm.from(request.group) : null;
    if (groupTerm !== null) {
      const normalized = groupTerm.prefixOfDepth(depth);
      if (normalized === null || !normalized.equals(groupTerm)) {
        throw new KeystoneColocationError(
          `tx() group must have exact tuple depth ${depth} (colocationDepth=${depth})`,
        );
      }
      groupTerm = normalized;
    }

    const assertInGroup = (term: OrderedTerm): void => {
      const prefix = term.prefixOfDepth(depth);
      if (prefix === null) {
        throw new KeystoneColocationError(
          `tx() key must have at least ${depth} tuple elements (colocationDepth=${depth})`,
        );
      }
      if (groupTerm === null) {
        groupTerm = prefix;
      } else if (!prefix.equals(groupTerm)) {
        throw new KeystoneColocationError(
          `tx() key does not belong to colocation group (colocationDepth=${depth})`,
        );
      }
    };

    const nowMs = this.getNow();

    // Validate all checks & ops upfront.
    const parsedChecks = checks.map((check) => {
      const term = OrderedTerm.from(check.key);
      assertInGroup(term);
      const raw = check as Record<string, unknown>;
      const predCount =
        (raw["ifAbsent"] === true ? 1 : 0) +
        (raw["ifExists"] === true ? 1 : 0) +
        (raw["expected"] !== undefined ? 1 : 0) +
        (raw["expectedVersion"] !== undefined ? 1 : 0);
      if (predCount !== 1) {
        throw new RangeError(
          "tx() check must specify exactly one of ifAbsent, ifExists, expected, or expectedVersion",
        );
      }
      if ("ifAbsent" in check && check.ifAbsent === true) {
        return { kind: "ifAbsent" as const, term };
      }
      if ("ifExists" in check && check.ifExists === true) {
        return { kind: "ifExists" as const, term };
      }
      if ("expected" in check && check.expected !== undefined) {
        return {
          kind: "expected" as const,
          term,
          expected: EncodedValue.encode(check.expected, formatKeyContext(this.name, term)),
        };
      }
      if ("expectedVersion" in check && check.expectedVersion !== undefined) {
        return {
          kind: "expectedVersion" as const,
          term,
          expectedVersion: LamportVersion.parse(check.expectedVersion),
        };
      }
      throw new RangeError("Invalid tx() check");
    });

    const parsedOps = ops.map((op) => {
      const term = OrderedTerm.from(op.key);
      assertInGroup(term);
      if (op.op === "put") {
        const expiresAtMs = this.resolveExpiresAt(op, "tx", nowMs);
        return {
          op: "put" as const,
          term,
          value: EncodedValue.encode(op.value, formatKeyContext(this.name, term)),
          expiresAtMs,
        };
      }
      return { op: "rm" as const, term };
    });

    // Phase 1: Evaluate all checks against live state.
    for (let i = 0; i < parsedChecks.length; i += 1) {
      const check = parsedChecks[i]!;
      const live = this.getLiveRow(check.term.toHex(), nowMs);
      let ok = false;
      if (check.kind === "ifAbsent") ok = live === null;
      else if (check.kind === "ifExists") ok = live !== null;
      else if (check.kind === "expected") ok = live !== null && live.value.equals(check.expected);
      else ok = live !== null && live.version === check.expectedVersion;

      if (!ok) {
        return {
          committed: false,
          conflict: {
            checkIndex: i,
            key: check.term.decode(),
            found: live !== null,
            ...(live !== null ? { value: live.value.decode(), version: live.version } : {}),
            ...(live !== null && live.expiresAtMs !== null
              ? { expiresAtMs: live.expiresAtMs }
              : {}),
          },
        };
      }
    }

    // Phase 2: Apply all ops atomically.
    const versions: LamportVersion[] = [];
    for (const op of parsedOps) {
      const keyHex = op.term.toHex();
      if (op.op === "put") {
        const nextVersion = LamportVersion.next(this.versionClock);
        this.versionClock = nextVersion;
        versions.push(nextVersion);
        this.rows.set(keyHex, {
          key: op.term,
          keyHex,
          value: op.value,
          version: nextVersion,
          expiresAtMs: op.expiresAtMs,
        });
        this.emitWatch({
          type: "put",
          key: op.term.decode(),
          keyTerm: op.term,
          value: op.value.decode(),
          version: nextVersion,
          ...(op.expiresAtMs !== null ? { expiresAtMs: op.expiresAtMs } : {}),
        });
      } else {
        const live = this.getLiveRow(keyHex, nowMs);
        this.rows.delete(keyHex);
        if (live !== null) {
          const nextVersion = LamportVersion.next(this.versionClock);
          this.versionClock = nextVersion;
          versions.push(nextVersion);
          this.emitWatch({
            type: "rm",
            key: op.term.decode(),
            keyTerm: op.term,
            value: undefined,
            version: nextVersion,
          });
        } else {
          versions.push(this.versionClock);
        }
      }
    }

    return {
      committed: true,
      version: this.versionClock,
      versions,
    };
  }

  subscribe(
    prefix: TupleKey | OrderedTerm,
    options?: { readonly includeInitial?: boolean },
  ): AsyncIterable<WatchEvent> & AsyncDisposable & { close(): void } {
    const bounds = resolvePrefixBounds(prefix);
    const watcher: MemoryWatcher = {
      prefixHex: bounds.prefix.toHex(),
      endHex: bounds.endBound !== null ? bounds.endBound.toHex() : null,
      queue: [],
      waiters: [],
      closed: false,
    };
    if (options?.includeInitial === true) {
      const nowMs = this.getNow();
      const initial = Array.from(this.rows.values())
        .filter((r) => {
          if (r.expiresAtMs !== null && r.expiresAtMs <= nowMs) return false;
          if (r.keyHex < watcher.prefixHex) return false;
          if (watcher.endHex !== null && r.keyHex >= watcher.endHex) return false;
          return true;
        })
        .sort((a, b) => (a.keyHex < b.keyHex ? -1 : a.keyHex > b.keyHex ? 1 : 0));
      for (const row of initial) {
        watcher.queue.push({
          type: "put",
          key: row.key.decode(),
          keyTerm: row.key,
          value: row.value.decode(),
          version: row.version,
          ...(row.expiresAtMs !== null ? { expiresAtMs: row.expiresAtMs } : {}),
        });
      }
    }
    this.watchers.add(watcher);

    const close = (): void => {
      if (watcher.closed) return;
      watcher.closed = true;
      this.watchers.delete(watcher);
      while (watcher.waiters.length > 0) {
        const waiter = watcher.waiters.shift();
        waiter?.({ value: undefined, done: true });
      }
    };

    const iterator: AsyncIterableIterator<WatchEvent> = {
      next(): Promise<IteratorResult<WatchEvent>> {
        const nextEvent = watcher.queue.shift();
        if (nextEvent !== undefined) {
          return Promise.resolve({ value: nextEvent, done: false });
        }
        if (watcher.closed) {
          return Promise.resolve({ value: undefined, done: true });
        }
        return new Promise<IteratorResult<WatchEvent>>((resolve) => {
          watcher.waiters.push(resolve);
        });
      },
      return(): Promise<IteratorResult<WatchEvent>> {
        close();
        return Promise.resolve({ value: undefined, done: true });
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };

    return {
      close,
      async [Symbol.asyncDispose](): Promise<void> {
        close();
      },
      [Symbol.asyncIterator]() {
        return iterator;
      },
    };
  }

  [Symbol.dispose](): void {
    // No-op for `using table = db.open(...)` parity with Workers RPC `KeystoneTable`.
  }
}

export interface MemoryKeystone {
  open(table: TableName | string, options?: MemoryOpenTableOptions): MemoryKeystoneTable;
  tables(): readonly TableName[];
  clear(): void;
  /** Advance the internal virtual clock by `ms` (only when no custom `now` was passed). */
  advanceTime(ms: number): void;
  /** Set the internal virtual clock to an exact epoch timestamp (only when no custom `now` was passed). */
  setNow(epochMs: number): void;
  /** Read the current clock timestamp. */
  now(): number;
}

// Create an isolated in-memory KeystoneDB instance for fast, zero-drift unit tests.
export function createMemoryKeystone(options: MemoryKeystoneOptions = {}): MemoryKeystone {
  let virtualOffsetMs = 0;
  let pinnedNowMs: number | null = null;
  const getNow = (): number => {
    if (options.now !== undefined) return options.now();
    if (pinnedNowMs !== null) return pinnedNowMs;
    return Date.now() + virtualOffsetMs;
  };
  const tables = new Map<TableName, MemoryKeystoneTable>();

  return {
    open(table: TableName | string, openOptions?: MemoryOpenTableOptions): MemoryKeystoneTable {
      const name = TableName.parse(table);
      const existing = tables.get(name);
      if (existing !== undefined) {
        existing.assertColocationDepth(openOptions?.colocationDepth);
        return existing;
      }
      const created = new MemoryKeystoneTable(name, openOptions, getNow);
      tables.set(name, created);
      return created;
    },
    tables(): readonly TableName[] {
      return Array.from(tables.keys());
    },
    clear(): void {
      tables.clear();
    },
    advanceTime(ms: number): void {
      if (options.now !== undefined) {
        throw new Error("advanceTime() cannot be used when a custom `now` function is provided");
      }
      if (!Number.isFinite(ms)) {
        throw new RangeError(`advanceTime() ms must be finite, got ${ms}`);
      }
      if (pinnedNowMs !== null) {
        pinnedNowMs += ms;
      } else {
        virtualOffsetMs += ms;
      }
    },
    setNow(epochMs: number): void {
      if (options.now !== undefined) {
        throw new Error("setNow() cannot be used when a custom `now` function is provided");
      }
      if (!Number.isFinite(epochMs)) {
        throw new RangeError(`setNow() epochMs must be finite, got ${epochMs}`);
      }
      pinnedNowMs = epochMs;
    },
    now: getNow,
  };
}
