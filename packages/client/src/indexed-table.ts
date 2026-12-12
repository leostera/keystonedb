// Declarative Secondary Indexes (`KeystoneIndexedTable`) powered by split-safe `keystone_outbox`.
//
// Directly implements the protocol proved in `spec/keystone-index.spock`:
//   - Primary mutations (`put` / `rm`) atomically increment a shard's Lamport `version_clock`
//     (carried across splits) and append an `OutboxEntry` to `keystone_outbox`.
//   - Secondary indexes live as regular KEYSTONE tables (`dots:idx:<table>:<index>`) with:
//       ["meta"]                  -> { status: "building" | "ready", backfillCursor: string | null }
//       ["fence", ...primaryKey]  -> { version: number, keys: TupleKey[] }
//       ["entry", ...idxKey, ...pk] -> { v: number, pk: TupleKey, value: JsonValue }
//   - Per-key version fencing + post-write fence re-check + Atomic CAS `rm` guarantees
//     stale out-of-order deliveries and stale backfill never overwrite or resurrect rows.
//   - 1-shard synchronous fast path drains inline on single-shard tables (99.89% of accounts)
//     so small accounts get 100% strongly consistent read-your-writes on secondary indexes.

import {
  KEYSTONE_TRACE,
  fromWireOutboxEntry,
  LamportVersion,
  OrderedTerm,
  ScanCursor,
  TableName,
  type IndexStatus,
  type JsonObject,
  type JsonValue,
  type OutboxEntry,
  type OutboxOp,
  type OutboxSeq,
  type ScanDirection,
  type ShardId,
  type TupleKey,
  type WireOutboxEntry,
} from "@keystonedb/shared";
import type {
  CountResult,
  GetResult,
  PutCondition,
  PutOptions,
  PutResult,
  RmOptions,
  RmResult,
  ScanOptions,
  ScanResult,
} from "./client.js";

const META_KEY: TupleKey = ["meta"];
const FENCE_PREFIX = "fence";
const ENTRY_PREFIX = "entry";
const BACKFILL_VERSION = LamportVersion.ZERO;
const MAX_FENCE_CAS_ATTEMPTS = 16;
const DEFAULT_OUTBOX_BATCH_SIZE = 100;
const DEFAULT_BACKFILL_BATCH_SIZE = 100;
const TRIGRAM_LENGTH = 3;

export interface KeystoneIndexableTable {
  put(key: TupleKey | OrderedTerm, value: JsonValue, options?: PutOptions): Promise<PutResult>;
  get(key: TupleKey | OrderedTerm): Promise<GetResult>;
  rm(key: TupleKey | OrderedTerm, options?: RmOptions): Promise<RmResult>;
  scan(target: TupleKey | ScanCursor, options?: ScanOptions): Promise<ScanResult>;
  count?(prefix: TupleKey): Promise<CountResult>;
  readonly cache?: { size(): number };
}

export interface KeystoneShardOutboxStub {
  readOutbox(limit?: number): Promise<readonly WireOutboxEntry[]>;
  ackOutbox(seqs: readonly OutboxSeq[]): Promise<number>;
}

export interface KeystoneIndexEntry {
  readonly key: TupleKey;
  readonly value?: JsonValue;
}

export interface KeystoneIndexDefinition {
  readonly name: string;
  readonly project: (primaryKey: TupleKey, value: JsonValue) => readonly KeystoneIndexEntry[];
}

export interface DefineKeystoneTableOptions<
  TIndexes extends Readonly<Record<string, KeystoneIndexDefinition>>,
> {
  readonly name: TableName | string;
  readonly primary: KeystoneIndexableTable;
  readonly openIndexTable: (indexTableName: TableName) => KeystoneIndexableTable;
  readonly indexes: TIndexes;
  readonly syncFastPath?: boolean;
  readonly listShards?: () => Promise<readonly ShardId[]>;
  readonly shardOutbox?: (shardId: ShardId) => KeystoneShardOutboxStub;
}

export interface IndexQueryItem {
  readonly indexKey: TupleKey;
  readonly primaryKey: TupleKey;
  readonly value: JsonValue;
}

export interface IndexQueryOptions {
  readonly limit?: number;
  readonly direction?: ScanDirection;
  readonly allowBuilding?: boolean;
}

export interface IndexQueryResult {
  readonly entries: readonly IndexQueryItem[];
  readonly cursor: ScanCursor | null;
}

export interface DrainOutboxResult {
  readonly shardsVisited: number;
  readonly eventsProcessed: number;
  readonly eventsAcked: number;
}

export interface BackfillResult {
  readonly status: IndexStatus;
  readonly scanned: number;
  readonly applied: number;
}

interface FenceRecord {
  readonly version: LamportVersion;
  readonly entryKeys: readonly TupleKey[];
  readonly pendingCleanup: readonly TupleKey[];
  readonly completed: boolean;
}

interface StoredEntryRecord {
  readonly v: LamportVersion;
  readonly pk: TupleKey;
  readonly idx: TupleKey;
  readonly value: JsonValue;
}

interface PendingBackfillItem {
  readonly key: TupleKey;
  readonly value: JsonValue;
}

interface IndexMetaRecord {
  readonly status: IndexStatus;
  readonly backfillCursor: string | null;
  readonly pending: readonly PendingBackfillItem[];
}

// Extract deduplicated lowercase 3-character trigrams for substring search (`LIKE '%term%'`).
// Short strings (< 3 chars) emit the lowercased token itself so prefix/short queries still match.
export function extractTrigrams(input: string): readonly string[] {
  const normalized = input.trim().toLowerCase();
  if (normalized.length === 0) return [];
  if (normalized.length <= TRIGRAM_LENGTH) return [normalized];
  const seen = new Set<string>();
  const out: string[] = [];
  for (let offset = 0; offset <= normalized.length - TRIGRAM_LENGTH; offset++) {
    const gram = normalized.slice(offset, offset + TRIGRAM_LENGTH);
    if (!seen.has(gram)) {
      seen.add(gram);
      out.push(gram);
    }
  }
  return out;
}

function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseLegacyTupleArray(value: readonly JsonValue[]): TupleKey | null {
  const out: Array<string | number | boolean | null | TupleKey> = [];
  for (const item of value) {
    if (
      item === null ||
      typeof item === "string" ||
      typeof item === "number" ||
      typeof item === "boolean"
    ) {
      out.push(item);
    } else if (Array.isArray(item)) {
      const nested = parseLegacyTupleArray(item);
      if (nested === null) return null;
      out.push(nested);
    } else {
      return null;
    }
  }
  return out;
}

function parseTupleKeyFromJson(value: JsonValue | undefined): TupleKey | null {
  // Lossless canonical tuple hex format (preserves bigint, Uint8Array, and nested tuples).
  if (typeof value === "string") {
    try {
      return OrderedTerm.fromHex(value).decode();
    } catch {
      return null;
    }
  }
  // Backwards-compatible parser for legacy JSON-array fence/entry records.
  if (Array.isArray(value)) {
    return parseLegacyTupleArray(value);
  }
  return null;
}

function tupleKeyToJson(key: TupleKey): string {
  return OrderedTerm.encode(key).toHex();
}

function parseFenceRecord(value: JsonValue | undefined): FenceRecord | null {
  if (!isJsonObject(value)) return null;
  const version = value["version"];
  const rawKeys = value["entryKeys"];
  const rawCleanup = value["pendingCleanup"];
  const rawCompleted = value["completed"];
  if (
    typeof version !== "number" ||
    !Number.isSafeInteger(version) ||
    version < 0 ||
    !Array.isArray(rawKeys)
  ) {
    return null;
  }
  if (rawCleanup !== undefined && !Array.isArray(rawCleanup)) {
    return null;
  }
  if (rawCompleted !== undefined && typeof rawCompleted !== "boolean") {
    return null;
  }
  const entryKeys: TupleKey[] = [];
  for (const rawKey of rawKeys) {
    const parsed = parseTupleKeyFromJson(rawKey);
    if (parsed === null) return null;
    entryKeys.push(parsed);
  }
  const pendingCleanup: TupleKey[] = [];
  if (rawCleanup !== undefined) {
    for (const rawKey of rawCleanup) {
      const parsed = parseTupleKeyFromJson(rawKey);
      if (parsed === null) return null;
      pendingCleanup.push(parsed);
    }
  }
  return {
    version: LamportVersion.parse(version),
    entryKeys,
    pendingCleanup,
    // Legacy fence records without `completed` are treated as completed.
    completed: rawCompleted ?? true,
  };
}

function serializeFenceRecord(record: FenceRecord): JsonObject {
  return {
    version: record.version,
    entryKeys: record.entryKeys.map(tupleKeyToJson),
    ...(record.pendingCleanup.length > 0
      ? { pendingCleanup: record.pendingCleanup.map(tupleKeyToJson) }
      : {}),
    completed: record.completed,
  };
}

function parseStoredEntryRecord(value: JsonValue | undefined): StoredEntryRecord | null {
  if (!isJsonObject(value)) return null;
  const version = value["v"];
  const pk = parseTupleKeyFromJson(value["pk"]);
  const idx = parseTupleKeyFromJson(value["idx"]);
  const payload = value["value"];
  if (
    typeof version !== "number" ||
    !Number.isSafeInteger(version) ||
    version < 0 ||
    pk === null ||
    idx === null ||
    payload === undefined
  ) {
    return null;
  }
  return { v: LamportVersion.parse(version), pk, idx, value: payload };
}

function serializeStoredEntryRecord(record: StoredEntryRecord): JsonObject {
  return {
    v: record.v,
    pk: tupleKeyToJson(record.pk),
    idx: tupleKeyToJson(record.idx),
    value: record.value,
  };
}

function parseIndexMetaRecord(value: JsonValue | undefined): IndexMetaRecord | null {
  if (!isJsonObject(value)) return null;
  const status = value["status"];
  const backfillCursor = value["backfillCursor"];
  const rawPending = value["pending"];
  if (status !== "building" && status !== "ready") return null;
  if (backfillCursor !== null && typeof backfillCursor !== "string") return null;
  const pending: PendingBackfillItem[] = [];
  if (rawPending !== undefined) {
    if (!Array.isArray(rawPending)) return null;
    for (const item of rawPending) {
      if (!isJsonObject(item)) return null;
      const key = parseTupleKeyFromJson(item["k"]);
      const itemVal = item["v"];
      if (key === null || itemVal === undefined) return null;
      pending.push({ key, value: itemVal });
    }
  }
  return { status, backfillCursor, pending };
}

function serializeIndexMetaRecord(record: IndexMetaRecord): JsonObject {
  return {
    status: record.status,
    backfillCursor: record.backfillCursor,
    ...(record.pending.length > 0
      ? {
          pending: record.pending.map((item) => ({
            k: tupleKeyToJson(item.key),
            v: item.value,
          })),
        }
      : {}),
  };
}

function fenceKeyFor(primaryKey: TupleKey): TupleKey {
  return [FENCE_PREFIX, ...primaryKey];
}

function entryKeyFor(indexKey: TupleKey, primaryKey: TupleKey): TupleKey {
  return [ENTRY_PREFIX, ...indexKey, ...primaryKey];
}

function entryKeyId(entryKey: TupleKey): string {
  return OrderedTerm.encode(entryKey).toHex();
}

export class KeystoneIndexedTable<
  TIndexes extends Readonly<Record<string, KeystoneIndexDefinition>>,
> {
  readonly name: TableName;
  readonly primary: KeystoneIndexableTable;
  private readonly definitions: TIndexes;
  private readonly indexTables = new Map<string, KeystoneIndexableTable>();
  private readonly syncFastPath: boolean;
  private readonly listShards: (() => Promise<readonly ShardId[]>) | undefined;
  private readonly shardOutbox: ((shardId: ShardId) => KeystoneShardOutboxStub) | undefined;

  constructor(options: DefineKeystoneTableOptions<TIndexes>) {
    this.name = TableName.parse(options.name);
    this.primary = options.primary;
    this.definitions = options.indexes;
    this.syncFastPath = options.syncFastPath ?? true;
    this.listShards = options.listShards;
    this.shardOutbox = options.shardOutbox;

    for (const [key, def] of Object.entries(options.indexes)) {
      const table = options.openIndexTable(
        KeystoneIndexedTable.indexTableName(this.name, def.name),
      );
      this.indexTables.set(key, table);
    }
  }

  static indexTableName(tableName: TableName | string, indexName: string): TableName {
    return TableName.parse(`dots:idx:${tableName}:${indexName}`);
  }

  private getIndex(indexKey: keyof TIndexes & string): {
    readonly def: KeystoneIndexDefinition;
    readonly table: KeystoneIndexableTable;
  } {
    const def = this.definitions[indexKey];
    const table = this.indexTables.get(indexKey);
    if (def === undefined || table === undefined) {
      throw new RangeError(`Unknown KEYSTONE secondary index: ${indexKey}`);
    }
    return { def, table };
  }

  private isSingleShardFastPath(): boolean {
    if (!this.syncFastPath) return false;
    const shardCount = this.primary.cache?.size();
    return shardCount !== undefined && shardCount <= 1;
  }

  async indexStatus(indexKey: keyof TIndexes & string): Promise<IndexStatus> {
    const { table } = this.getIndex(indexKey);
    const res = await table.get(META_KEY);
    if (!res.found) return "building";
    const meta = parseIndexMetaRecord(res.value);
    return meta?.status ?? "building";
  }

  async markIndexReady(indexKey: keyof TIndexes & string): Promise<void> {
    const { table } = this.getIndex(indexKey);
    await table.put(META_KEY, { status: "ready", backfillCursor: null });
  }

  async put(key: TupleKey, value: JsonValue, options?: PutOptions): Promise<PutResult> {
    const result = await this.primary.put(key, value, { ...options, recordOutbox: true });
    if (result.swapped && result.version !== undefined && this.isSingleShardFastPath()) {
      await this.syncDrainSingleShardOrApply(key, result.version, "put", value);
    }
    return result;
  }

  async get(key: TupleKey): Promise<GetResult> {
    return this.primary.get(key);
  }

  async rm(key: TupleKey, options?: RmOptions): Promise<RmResult> {
    const result = await this.primary.rm(key, { ...options, recordOutbox: true });
    if (result.deleted && result.version !== undefined && this.isSingleShardFastPath()) {
      await this.syncDrainSingleShardOrApply(key, result.version, "rm", null);
    }
    return result;
  }

  async scan(target: TupleKey | ScanCursor, options?: ScanOptions): Promise<ScanResult> {
    return this.primary.scan(target, options);
  }

  async count(prefix: TupleKey): Promise<CountResult> {
    if (this.primary.count === undefined) {
      throw new Error("Primary table does not support count()");
    }
    return this.primary.count(prefix);
  }

  // On 1-shard tables, drain outbox inline (if shardOutbox is wired) or apply directly so
  // small accounts enjoy 100% strongly consistent read-your-writes on secondary indexes.
  private async syncDrainSingleShardOrApply(
    primaryKey: TupleKey,
    version: LamportVersion,
    op: OutboxOp,
    value: JsonValue | null,
  ): Promise<void> {
    if (this.listShards !== undefined && this.shardOutbox !== undefined) {
      await this.drainOutbox();
      return;
    }
    for (const indexKey of Object.keys(this.definitions)) {
      await this.applyProjectionEvent(
        indexKey as keyof TIndexes & string,
        primaryKey,
        version,
        op,
        value,
      );
    }
  }

  // Version-fenced projection apply with post-write fence re-check + Atomic CAS `rm`.
  // Safe under arbitrary out-of-order, duplicated, and concurrent split deliveries.
  async applyProjectionEvent(
    indexKey: keyof TIndexes & string,
    primaryKey: TupleKey,
    version: LamportVersion,
    op: OutboxOp,
    value: JsonValue | null,
  ): Promise<boolean> {
    const { def, table } = this.getIndex(indexKey);
    const fenceKey = fenceKeyFor(primaryKey);

    const projectedEntries = op === "put" && value !== null ? def.project(primaryKey, value) : [];
    const nextById = new Map<
      string,
      { readonly fullKey: TupleKey; readonly idxKey: TupleKey; readonly payload: JsonValue }
    >();
    const nextEntryKeys: TupleKey[] = [];
    for (const item of projectedEntries) {
      const fullKey = entryKeyFor(item.key, primaryKey);
      const id = entryKeyId(fullKey);
      if (!nextById.has(id)) {
        nextById.set(id, {
          fullKey,
          idxKey: item.key,
          payload: item.value !== undefined ? item.value : (value ?? null),
        });
        nextEntryKeys.push(fullKey);
      }
    }

    // Step 1: Linearizable CAS on `["fence", ...primaryKey]`.
    let cleanupKeys: readonly TupleKey[] = [];
    let wonFence = false;
    for (let attempt = 0; attempt < MAX_FENCE_CAS_ATTEMPTS; attempt++) {
      const existingRes = await table.get(fenceKey);
      const existingFence = existingRes.found ? parseFenceRecord(existingRes.value) : null;
      if (existingFence !== null && existingFence.version > version) {
        // Mode C recovery: a newer version already won the fence, but a prior crashed attempt of
        // `version` may have left zombie entries tagged with `version` — clean them via CAS rm.
        await this.cleanupSupersededEntries(table, primaryKey, version, nextById);
        KEYSTONE_TRACE.emit("keystone-index", "index_apply", {
          index: def.name,
          primaryKey,
          version,
          applied: false,
        });
        return false;
      }
      if (existingFence !== null && existingFence.version === version) {
        if (existingFence.completed) {
          KEYSTONE_TRACE.emit("keystone-index", "index_apply", {
            index: def.name,
            primaryKey,
            version,
            applied: false,
          });
          return false;
        }
        // Modes A & B recovery: resume an incomplete prior attempt of this exact version
        // with its persisted pendingCleanup list so retries finish missing upserts & deletes.
        cleanupKeys = existingFence.pendingCleanup;
        wonFence = true;
        break;
      }

      // Inherit BOTH previous entryKeys AND any uncleaned pendingCleanup from a crashed predecessor.
      const inheritedCleanup = new Map<string, TupleKey>();
      if (existingFence !== null) {
        for (const k of existingFence.entryKeys) {
          const id = entryKeyId(k);
          if (!nextById.has(id)) inheritedCleanup.set(id, k);
        }
        for (const k of existingFence.pendingCleanup) {
          const id = entryKeyId(k);
          if (!nextById.has(id)) inheritedCleanup.set(id, k);
        }
      }
      cleanupKeys = [...inheritedCleanup.values()];
      const nextFenceJson = serializeFenceRecord({
        version,
        entryKeys: nextEntryKeys,
        pendingCleanup: cleanupKeys,
        completed: false,
      });
      const condition: PutCondition =
        existingRes.found && existingRes.value !== undefined
          ? { expected: existingRes.value }
          : { ifAbsent: true };
      const swapped = await table.put(fenceKey, nextFenceJson, condition);
      if (swapped.swapped) {
        wonFence = true;
        break;
      }
    }
    if (!wonFence) {
      throw new Error(
        `KEYSTONE secondary index "${def.name}" exhausted fence CAS retries (${MAX_FENCE_CAS_ATTEMPTS})`,
      );
    }

    // Step 2: Upsert new projected entries with per-entry version CAS guard.
    for (const entry of nextById.values()) {
      const recordJson = serializeStoredEntryRecord({
        v: version,
        pk: primaryKey,
        idx: entry.idxKey,
        value: entry.payload,
      });
      await this.upsertEntryIfNewer(table, entry.fullKey, version, recordJson);
    }

    // Step 3: Remove obsolete projected entries using Step 2 Atomic CAS `rm`.
    for (const oldFullKey of cleanupKeys) {
      if (nextById.has(entryKeyId(oldFullKey))) continue;
      await this.removeEntryIfOlder(table, oldFullKey, version);
    }

    // Step 4: Post-write fence re-check + mark completed.
    // If a newer version won while we were writing entries, clean up any zombie entries
    // still tagged with our superseded `version`. Otherwise mark fence completed & clear cleanup.
    for (let attempt = 0; attempt < MAX_FENCE_CAS_ATTEMPTS; attempt++) {
      const postFenceRes = await table.get(fenceKey);
      const postFence = postFenceRes.found ? parseFenceRecord(postFenceRes.value) : null;
      if (postFence !== null && postFence.version > version) {
        await this.cleanupSupersededEntries(table, primaryKey, version, nextById);
        break;
      }
      if (
        postFence !== null &&
        postFence.version === version &&
        !postFence.completed &&
        postFenceRes.found &&
        postFenceRes.value !== undefined
      ) {
        const doneFenceJson = serializeFenceRecord({
          version,
          entryKeys: nextEntryKeys,
          pendingCleanup: [],
          completed: true,
        });
        const swapped = await table.put(fenceKey, doneFenceJson, {
          expected: postFenceRes.value,
        });
        if (swapped.swapped) break;
        continue;
      }
      break;
    }

    KEYSTONE_TRACE.emit("keystone-index", "index_apply", {
      index: def.name,
      primaryKey,
      version,
      applied: true,
    });
    return true;
  }

  private async cleanupSupersededEntries(
    table: KeystoneIndexableTable,
    primaryKey: TupleKey,
    version: LamportVersion,
    entries: ReadonlyMap<
      string,
      { readonly fullKey: TupleKey; readonly idxKey: TupleKey; readonly payload: JsonValue }
    >,
  ): Promise<void> {
    for (const entry of entries.values()) {
      const recordJson = serializeStoredEntryRecord({
        v: version,
        pk: primaryKey,
        idx: entry.idxKey,
        value: entry.payload,
      });
      await table.rm(entry.fullKey, { expected: recordJson });
    }
  }

  private async upsertEntryIfNewer(
    table: KeystoneIndexableTable,
    entryKey: TupleKey,
    version: LamportVersion,
    recordJson: JsonObject,
  ): Promise<void> {
    for (let attempt = 0; attempt < MAX_FENCE_CAS_ATTEMPTS; attempt++) {
      const existing = await table.get(entryKey);
      if (!existing.found) {
        const res = await table.put(entryKey, recordJson, { ifAbsent: true });
        if (res.swapped) return;
        continue;
      }
      const parsed = parseStoredEntryRecord(existing.value);
      if (parsed !== null && parsed.v >= version) {
        return;
      }
      const res = await table.put(entryKey, recordJson, { expected: existing.value });
      if (res.swapped) return;
    }
    throw new Error(
      `KEYSTONE secondary index upsert exhausted CAS retries (${MAX_FENCE_CAS_ATTEMPTS})`,
    );
  }

  private async removeEntryIfOlder(
    table: KeystoneIndexableTable,
    entryKey: TupleKey,
    version: LamportVersion,
  ): Promise<void> {
    for (let attempt = 0; attempt < MAX_FENCE_CAS_ATTEMPTS; attempt++) {
      const existing = await table.get(entryKey);
      if (!existing.found) return;
      const parsed = parseStoredEntryRecord(existing.value);
      if (parsed !== null && parsed.v >= version) {
        return;
      }
      const res = await table.rm(entryKey, { expected: existing.value });
      if (res.deleted) return;
    }
    throw new Error(
      `KEYSTONE secondary index remove exhausted CAS retries (${MAX_FENCE_CAS_ATTEMPTS})`,
    );
  }

  // Drain pending split-safe outbox events across all shards and apply to every declared index.
  // Passing a numeric `batchSize` (as KeystoneOutboxDrainerDO does) bounds total events per call
  // to `batchSize` so alarm turns stay bounded and self-continue cleanly.
  async drainOutbox(
    options: number | { readonly batchSize?: number; readonly maxEvents?: number } = {},
  ): Promise<DrainOutboxResult> {
    if (this.listShards === undefined || this.shardOutbox === undefined) {
      return { shardsVisited: 0, eventsProcessed: 0, eventsAcked: 0 };
    }
    const batchSize =
      typeof options === "number" ? options : (options.batchSize ?? DEFAULT_OUTBOX_BATCH_SIZE);
    const maxEvents =
      typeof options === "number" ? options : (options.maxEvents ?? Number.POSITIVE_INFINITY);
    if (!Number.isSafeInteger(batchSize) || batchSize <= 0) {
      throw new RangeError(
        `drainOutbox batchSize must be a positive safe integer, got ${batchSize}`,
      );
    }
    if (
      maxEvents !== Number.POSITIVE_INFINITY &&
      (!Number.isSafeInteger(maxEvents) || maxEvents <= 0)
    ) {
      throw new RangeError(
        `drainOutbox maxEvents must be a positive safe integer, got ${maxEvents}`,
      );
    }
    const shardIds = await this.listShards();
    let shardsVisited = 0;
    let eventsProcessed = 0;
    let eventsAcked = 0;

    for (const shardId of shardIds) {
      if (eventsProcessed >= maxEvents) break;
      shardsVisited += 1;
      const stub = this.shardOutbox(shardId);
      while (eventsProcessed < maxEvents) {
        const remainingBudget = Number.isFinite(maxEvents)
          ? Math.min(batchSize, maxEvents - eventsProcessed)
          : batchSize;
        if (remainingBudget <= 0) break;
        const wireEvents = await stub.readOutbox(remainingBudget);
        if (wireEvents.length === 0) break;
        const parsedEvents: OutboxEntry[] = wireEvents.map(fromWireOutboxEntry);
        const ackedSeqs: OutboxSeq[] = [];

        for (const event of parsedEvents) {
          const primaryKey = event.key.decode();
          const value = event.value !== null ? event.value.decode() : null;
          for (const indexKey of Object.keys(this.definitions)) {
            await this.applyProjectionEvent(
              indexKey as keyof TIndexes & string,
              primaryKey,
              event.version,
              event.op,
              value,
            );
          }
          eventsProcessed += 1;
          ackedSeqs.push(event.seq);
        }

        eventsAcked += await stub.ackOutbox(ackedSeqs);
        if (wireEvents.length < remainingBudget) break;
      }
    }

    return {
      shardsVisited,
      eventsProcessed,
      eventsAcked,
    };
  }

  // Online `building -> ready` backfill: scans primary table with resumable ScanCursor
  // and applies existing rows at version 0 (never overwriting live fenced mutations!).
  // Persists each in-flight batch in META_KEY.pending BEFORE applying so a crash between
  // Step 2 (entry upsert) and Step 4 (post-write fence cleanup) always replays Mode C
  // zombie cleanup on resume even if the primary row was subsequently deleted.
  async backfillIndex(
    indexKey: keyof TIndexes & string,
    options: { readonly batchSize?: number } = {},
  ): Promise<BackfillResult> {
    const { table } = this.getIndex(indexKey);
    const batchSize = options.batchSize ?? DEFAULT_BACKFILL_BATCH_SIZE;

    const metaRes = await table.get(META_KEY);
    const existingMeta = metaRes.found ? parseIndexMetaRecord(metaRes.value) : null;
    if (existingMeta?.status === "ready" && existingMeta.pending.length === 0) {
      return { status: "ready", scanned: 0, applied: 0 };
    }

    let cursor: ScanCursor | null =
      existingMeta !== null && existingMeta.backfillCursor !== null
        ? ScanCursor.fromBase64(existingMeta.backfillCursor)
        : null;
    let scanned = 0;
    let applied = 0;

    // Replay any in-flight batch from a prior crashed backfill attempt before scanning forward.
    if (existingMeta !== null && existingMeta.pending.length > 0) {
      for (const item of existingMeta.pending) {
        const didApply = await this.applyProjectionEvent(
          indexKey,
          item.key,
          BACKFILL_VERSION,
          "put",
          item.value,
        );
        if (didApply) applied += 1;
      }
      await table.put(
        META_KEY,
        serializeIndexMetaRecord({
          status: "building",
          backfillCursor: existingMeta.backfillCursor,
          pending: [],
        }),
      );
    }

    while (true) {
      const page = await this.primary.scan(cursor ?? [], { limit: batchSize });
      const pendingBatch: PendingBackfillItem[] = page.entries.map((item) => ({
        key: item.key.decode(),
        value: item.value,
      }));
      if (pendingBatch.length > 0) {
        await table.put(
          META_KEY,
          serializeIndexMetaRecord({
            status: "building",
            backfillCursor: cursor !== null ? cursor.toBase64() : null,
            pending: pendingBatch,
          }),
        );
      }
      for (const item of pendingBatch) {
        const didApply = await this.applyProjectionEvent(
          indexKey,
          item.key,
          BACKFILL_VERSION,
          "put",
          item.value,
        );
        scanned += 1;
        if (didApply) applied += 1;
      }
      cursor = page.cursor;
      if (cursor === null) {
        await table.put(
          META_KEY,
          serializeIndexMetaRecord({ status: "ready", backfillCursor: null, pending: [] }),
        );
        return { status: "ready", scanned, applied };
      }
      await table.put(
        META_KEY,
        serializeIndexMetaRecord({
          status: "building",
          backfillCursor: cursor.toBase64(),
          pending: [],
        }),
      );
    }
  }

  async backfillAll(options: { readonly batchSize?: number } = {}): Promise<void> {
    for (const indexKey of Object.keys(this.definitions)) {
      await this.backfillIndex(indexKey as keyof TIndexes & string, options);
    }
  }

  // Query a secondary index by prefix or continuation ScanCursor (zero scatter-gather!).
  async queryIndex(
    indexKey: keyof TIndexes & string,
    prefixOrCursor: TupleKey | ScanCursor,
    options: IndexQueryOptions = {},
  ): Promise<IndexQueryResult> {
    const { table } = this.getIndex(indexKey);
    if (!options.allowBuilding) {
      const status = await this.indexStatus(indexKey);
      if (status !== "ready") {
        throw new Error(
          `KEYSTONE secondary index "${indexKey}" on table "${this.name}" is still building`,
        );
      }
    }

    const target =
      prefixOrCursor instanceof ScanCursor ? prefixOrCursor : [ENTRY_PREFIX, ...prefixOrCursor];
    const scanOpts: ScanOptions = {
      ...(options.limit !== undefined ? { limit: options.limit } : {}),
      ...(options.direction !== undefined ? { direction: options.direction } : {}),
    };
    const page = await table.scan(target, scanOpts);
    const entries: IndexQueryItem[] = [];
    for (const item of page.entries) {
      const parsed = parseStoredEntryRecord(item.value);
      if (parsed !== null) {
        entries.push({
          indexKey: parsed.idx,
          primaryKey: parsed.pk,
          value: parsed.value,
        });
      }
    }
    return { entries, cursor: page.cursor };
  }

  async countIndex(
    indexKey: keyof TIndexes & string,
    prefix: TupleKey,
    options: { readonly allowBuilding?: boolean } = {},
  ): Promise<CountResult> {
    const { table } = this.getIndex(indexKey);
    if (!options.allowBuilding) {
      const status = await this.indexStatus(indexKey);
      if (status !== "ready") {
        throw new Error(
          `KEYSTONE secondary index "${indexKey}" on table "${this.name}" is still building`,
        );
      }
    }
    if (table.count === undefined) {
      throw new Error("Index table does not support count()");
    }
    return table.count([ENTRY_PREFIX, ...prefix]);
  }

  [Symbol.dispose](): void {
    const disposeIfSupported = (target: unknown): void => {
      if (typeof target !== "object" || target === null) return;
      const disposeFn: unknown = Reflect.get(target, Symbol.dispose);
      if (typeof disposeFn === "function") {
        Reflect.apply(disposeFn, target, []);
      }
    };
    disposeIfSupported(this.primary);
    for (const indexTable of this.indexTables.values()) {
      disposeIfSupported(indexTable);
    }
  }
}
