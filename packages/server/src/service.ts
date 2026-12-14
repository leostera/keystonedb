// Deployable Cloudflare Workers RPC service for KEYSTONE (`env.KEYSTONE.open("table")`).

import {
  DEFAULT_MAX_ISOLATE_TABLE_CACHES,
  KeystoneClient,
  KeystoneWatchStream,
  resolvePrefixBounds,
  TableRouteCacheRegistry,
  toRpcWatchEvent,
  type BatchPutItem,
  type BatchRmItem,
  type CountResult,
  type DropTableResult,
  type KeystoneClientOptions,
  type GetResult,
  type PutOptions,
  type PutResult,
  type RmOptions,
  type RmRangeOptions,
  type RmRangeResult,
  type RmResult,
  type RpcWatchEvent,
  type RpcWatchNextResult,
  type ShardWatchQuery,
  type TxRequest,
  type TxResult,
  type WatchOptions,
} from "@keystonedb/client";
import {
  ColocationDepth,
  fromWireRouterTableStats,
  Jurisdiction,
  LamportVersion,
  OutboxSeq,
  ScanCursor,
  ScanCursorToken,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
  type JsonValue,
  type JurisdictionValue,
  type ScanDirection,
  type ShardStatus,
  type TupleKey,
  type WireOutboxEntry,
} from "@keystonedb/shared";
import { RpcTarget, WorkerEntrypoint } from "cloudflare:workers";
import { KeystoneRouterDO } from "./router-do.js";
import { KeystoneShardDO } from "./shard-do.js";

export interface KeystoneServiceEnv {
  readonly KEYSTONE_SHARD: DurableObjectNamespace<KeystoneShardDO>;
  readonly KEYSTONE_ROUTER?: DurableObjectNamespace<KeystoneRouterDO>;
}

export interface TableScanItem {
  readonly key: TupleKey;
  readonly value: JsonValue;
}

export interface TableScanOptions {
  readonly limit?: number;
  readonly direction?: ScanDirection;
}

export interface TableScanResult {
  readonly entries: readonly TableScanItem[];
  readonly cursor: ScanCursorToken | null;
}

export interface TableShardStats {
  readonly shardId: ShardId;
  readonly splitKeyHex: string;
  readonly hiHex: string | null;
  readonly rightShardId: ShardId | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: StatsEpoch;
  readonly seq: StatsSeq;
  readonly updatedAtMs: number;
}

export interface TableStatsResult {
  readonly rootId: ShardId;
  readonly routeCount: number;
  readonly totalRows: number;
  readonly totalLiveBytes: number;
  readonly totalRps: number;
  readonly shards: readonly TableShardStats[];
}

export type OpenTableClientOptions = Pick<
  KeystoneClientOptions,
  "defaultScanLimit" | "maxHops" | "maxRetries" | "routerRefreshAfterMoves" | "backoff"
> & {
  readonly jurisdiction?: Jurisdiction | JurisdictionValue;
  readonly colocationDepth?: ColocationDepth | number;
};

export { DEFAULT_MAX_ISOLATE_TABLE_CACHES, TableRouteCacheRegistry };

// Per-isolate route cache shared across requests and consumer Workers calling this KEYSTONE service.
export const ISOLATE_CACHES = new TableRouteCacheRegistry();

export type RpcWatchOptions = Pick<WatchOptions, "includeInitial" | "maxShards">;

// Workers RPC-safe watch subscription handle returned by `env.KEYSTONE.open(table).subscribe(...)`.
// Extends `RpcTarget` so it crosses Service Bindings cleanly, yields structured-cloneable
// `RpcWatchEvent` payloads via `next()`, and closes all shard WebSockets on `Symbol.dispose`.
export class KeystoneWatchHandle
  extends RpcTarget
  implements AsyncIterable<RpcWatchEvent>, AsyncDisposable
{
  private readonly stream: KeystoneWatchStream;

  constructor(stream: KeystoneWatchStream) {
    super();
    this.stream = stream;
  }

  async next(): Promise<RpcWatchNextResult> {
    const res = await this.stream.next();
    if (res.done) {
      return { done: true, value: undefined };
    }
    return { done: false, value: toRpcWatchEvent(res.value) };
  }

  close(): void {
    this.stream.close();
  }

  [Symbol.dispose](): void {
    this.stream.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.stream.close();
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<RpcWatchEvent> {
    return {
      next: async (): Promise<IteratorResult<RpcWatchEvent>> => {
        const res = await this.next();
        return res.done ? { value: undefined, done: true } : { value: res.value, done: false };
      },
      return: (): Promise<IteratorResult<RpcWatchEvent>> => {
        this.close();
        return Promise.resolve({ value: undefined, done: true });
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }
}

// Structured-cloneable RPC handle returned by `env.KEYSTONE.open(table)`.
export class KeystoneTable extends RpcTarget {
  static cacheKey(table: TableName | string, jurisdiction: Jurisdiction | null = null): TableName {
    const parsedTable = TableName.parse(table);
    return jurisdiction !== null ? TableName.parse(`${jurisdiction}:${parsedTable}`) : parsedTable;
  }

  private readonly client: KeystoneClient;
  private readonly shardNs: DurableObjectNamespace<KeystoneShardDO>;
  private readonly routerNs: DurableObjectNamespace<KeystoneRouterDO> | undefined;
  private readonly table: TableName;
  private readonly jurisdiction: Jurisdiction | null;
  private readonly colocationDepth: ColocationDepth | null;

  constructor(
    env: KeystoneServiceEnv,
    table: TableName | string,
    options?: OpenTableClientOptions,
  ) {
    super();
    const tableName = TableName.parse(table);
    const jurisdiction =
      options?.jurisdiction !== undefined ? Jurisdiction.parse(options.jurisdiction) : null;
    const colocationDepth = ColocationDepth.parseNullable(options?.colocationDepth);
    const shardNs =
      jurisdiction !== null ? env.KEYSTONE_SHARD.jurisdiction(jurisdiction) : env.KEYSTONE_SHARD;
    const routerNs =
      env.KEYSTONE_ROUTER !== undefined
        ? jurisdiction !== null
          ? env.KEYSTONE_ROUTER.jurisdiction(jurisdiction)
          : env.KEYSTONE_ROUTER
        : undefined;
    const rootShardId = ShardId.fromDoId(shardNs.idFromName(KeystoneShardDO.rootName(tableName)));
    const cache = ISOLATE_CACHES.getOrCreate(
      KeystoneTable.cacheKey(tableName, jurisdiction),
      rootShardId,
    );

    this.client = new KeystoneClient({
      ...options,
      tableName,
      ...(colocationDepth !== null ? { colocationDepth } : {}),
      rootShardId,
      cache,
      getShard: (shardId) => {
        const stub = shardNs.get(shardNs.idFromString(shardId));
        return {
          put: (key, value, expected, issuedAt, recordOutbox, expiresAtMs, expectedVersion) =>
            stub.put(
              key,
              value,
              expected,
              tableName,
              issuedAt,
              recordOutbox,
              jurisdiction,
              expiresAtMs,
              expectedVersion,
              colocationDepth,
            ),
          batchPut: (entries, issuedAt) =>
            stub.batchPut(entries, tableName, issuedAt, jurisdiction, colocationDepth),
          tx: (group, checks, ops, issuedAt) =>
            stub.tx(group, checks, ops, tableName, issuedAt, jurisdiction, colocationDepth),
          get: (key, issuedAt) => stub.get(key, issuedAt, tableName, jurisdiction, colocationDepth),
          batchGet: (keys, issuedAt) =>
            stub.batchGet(keys, tableName, issuedAt, jurisdiction, colocationDepth),
          rm: (key, expected, issuedAt, recordOutbox, expectedVersion) =>
            stub.rm(
              key,
              tableName,
              issuedAt,
              expected,
              recordOutbox,
              jurisdiction,
              expectedVersion,
              colocationDepth,
            ),
          batchRm: (entries, issuedAt) =>
            stub.batchRm(entries, tableName, issuedAt, jurisdiction, colocationDepth),
          rmRange: (startBound, endBound, limit, issuedAt, recordOutbox) =>
            stub.rmRange(
              startBound,
              endBound,
              limit,
              tableName,
              issuedAt,
              recordOutbox,
              jurisdiction,
              colocationDepth,
            ),
          dropShard: () => stub.dropShard(),
          scanPage: (cursor, endBound, limit, issuedAt, traceScanId, direction) =>
            stub.scanPage(
              cursor,
              endBound,
              limit,
              issuedAt,
              tableName,
              traceScanId,
              direction,
              jurisdiction,
              colocationDepth,
            ),
          countRange: (cursor, endBound, issuedAt, traceCountId) =>
            stub.countRange(
              cursor,
              endBound,
              issuedAt,
              tableName,
              traceCountId,
              jurisdiction,
              colocationDepth,
            ),
          openWatch: async (query: ShardWatchQuery): Promise<WebSocket> => {
            const url = new URL("https://keystone-shard.internal/watch");
            url.searchParams.set("table", tableName);
            if (jurisdiction !== null) {
              url.searchParams.set("jurisdiction", jurisdiction);
            }
            if (colocationDepth !== null) {
              url.searchParams.set("colocationDepth", String(colocationDepth));
            }
            if (query.prefixHex.length > 0) {
              url.searchParams.set("prefixHex", query.prefixHex);
            }
            if (query.endHex !== null) {
              url.searchParams.set("endHex", query.endHex);
            }
            if (query.afterVersion !== undefined) {
              url.searchParams.set("afterVersion", String(query.afterVersion));
            }
            const response = await stub.fetch(url.toString(), {
              headers: { Upgrade: "websocket" },
            });
            if (response.webSocket === null) {
              await response.body?.cancel();
              throw new Error(`Shard ${shardId} did not upgrade watch connection to WebSocket`);
            }
            return response.webSocket;
          },
        };
      },
      ...(routerNs !== undefined
        ? {
            router: {
              snapshot: () =>
                routerNs
                  .getByName(KeystoneRouterDO.nameFor(tableName))
                  .snapshot(tableName, jurisdiction, colocationDepth),
              resetTable: () =>
                routerNs
                  .getByName(KeystoneRouterDO.nameFor(tableName))
                  .resetTable(tableName, jurisdiction),
            },
          }
        : {}),
    });
    this.shardNs = shardNs;
    this.routerNs = routerNs;
    this.table = tableName;
    this.jurisdiction = jurisdiction;
    this.colocationDepth = colocationDepth;
  }
  put(key: TupleKey, value: JsonValue, options?: PutOptions): Promise<PutResult> {
    return this.client.put(key, value, options);
  }

  batchPut(items: readonly BatchPutItem[]): Promise<readonly PutResult[]> {
    return this.client.batchPut(items);
  }

  tx(request: TxRequest): Promise<TxResult> {
    return this.client.tx(request);
  }

  get(key: TupleKey): Promise<GetResult> {
    return this.client.get(key);
  }

  batchGet(keys: readonly TupleKey[]): Promise<readonly GetResult[]> {
    return this.client.batchGet(keys);
  }

  rm(key: TupleKey, options?: RmOptions): Promise<RmResult> {
    return this.client.rm(key, options);
  }

  batchRm(items: readonly (BatchRmItem | TupleKey)[]): Promise<readonly RmResult[]> {
    return this.client.batchRm(items);
  }

  rmRange(prefix: TupleKey, options?: RmRangeOptions): Promise<RmRangeResult> {
    return this.client.rmRange(prefix, options);
  }

  dropTable(): Promise<DropTableResult> {
    return this.client.dropTable();
  }

  async subscribe(prefix: TupleKey, options?: RpcWatchOptions): Promise<KeystoneWatchHandle> {
    const stream = await this.client.subscribe(prefix, options);
    return new KeystoneWatchHandle(stream);
  }

  // Upgrade an incoming HTTP WebSocket request directly to the owning shard's hibernatable /watch endpoint.
  async watchSocket(
    prefix: TupleKey,
    options?: {
      readonly shardId?: ShardId | string;
      readonly afterVersion?: number;
    },
  ): Promise<Response> {
    await this.client.warmFromRouter();
    const bounds = resolvePrefixBounds(prefix);
    const targetShardId =
      options?.shardId !== undefined
        ? ShardId.parse(options.shardId)
        : this.client.cache.lookup(bounds.prefix).shardId;
    const url = new URL("https://keystone-shard.internal/watch");
    url.searchParams.set("table", this.table);
    if (this.jurisdiction !== null) {
      url.searchParams.set("jurisdiction", this.jurisdiction);
    }
    if (this.colocationDepth !== null) {
      url.searchParams.set("colocationDepth", String(this.colocationDepth));
    }
    if (!bounds.prefix.isEmpty()) {
      url.searchParams.set("prefixHex", bounds.prefix.toHex());
    }
    if (bounds.endBound !== null) {
      url.searchParams.set("endHex", bounds.endBound.toHex());
    }
    if (options?.afterVersion !== undefined) {
      url.searchParams.set("afterVersion", String(LamportVersion.parse(options.afterVersion)));
    }
    return this.shardNs
      .get(this.shardNs.idFromString(targetShardId))
      .fetch(url.toString(), { headers: { Upgrade: "websocket" } });
  }

  // Return all known shard IDs for this table (union of KeystoneRouterDO + isolate cache).
  async listShards(): Promise<readonly ShardId[]> {
    const rootId = ShardId.fromDoId(this.shardNs.idFromName(KeystoneShardDO.rootName(this.table)));
    const seen = new Set<ShardId>([rootId]);
    for (const entry of this.client.cache.snapshot()) {
      seen.add(entry.shardId);
    }
    if (this.routerNs !== undefined) {
      const routes = await this.routerNs
        .getByName(KeystoneRouterDO.nameFor(this.table))
        .snapshot(this.table, this.jurisdiction);
      for (const route of routes) {
        seen.add(ShardId.parse(route.shardId));
      }
    }
    return [...seen];
  }

  // Enable split-safe `keystone_outbox` capture across every shard of this table.
  // Future child splits inherit `outbox_enabled = 1` automatically.
  async enableOutbox(): Promise<void> {
    const shards = await this.listShards();
    await Promise.all(
      shards.map((shardId) =>
        this.shardNs
          .get(this.shardNs.idFromString(shardId))
          .enableOutbox(this.table, this.jurisdiction),
      ),
    );
  }

  // Read pending outbox events from one shard (wire DTOs structured-cloneable across RPC).
  async readOutbox(shardId: ShardId | string, limit?: number): Promise<readonly WireOutboxEntry[]> {
    const id = ShardId.parse(shardId);
    return this.shardNs
      .get(this.shardNs.idFromString(id))
      .readOutbox(limit, this.table, this.jurisdiction);
  }

  // Acknowledge applied outbox event sequences on one shard (apply-before-ack discipline).
  async ackOutbox(
    shardId: ShardId | string,
    seqs: readonly (OutboxSeq | number)[],
  ): Promise<number> {
    const id = ShardId.parse(shardId);
    const parsedSeqs = seqs.map((seq) => OutboxSeq.parse(seq));
    return this.shardNs
      .get(this.shardNs.idFromString(id))
      .ackOutbox(parsedSeqs, this.table, this.jurisdiction);
  }

  count(prefix: TupleKey): Promise<CountResult> {
    return this.client.count(prefix);
  }

  // 1-RPC table telemetry from KeystoneRouterDO (hi, rows, liveBytes, rps per shard).
  async stats(): Promise<TableStatsResult> {
    if (this.routerNs === undefined) {
      const rootId = ShardId.fromDoId(
        this.shardNs.idFromName(KeystoneShardDO.rootName(this.table)),
      );
      return {
        rootId,
        routeCount: 1,
        totalRows: 0,
        totalLiveBytes: 0,
        totalRps: 0,
        shards: [
          {
            shardId: rootId,
            splitKeyHex: "",
            hiHex: null,
            rightShardId: null,
            status: "active",
            rowCount: 0,
            liveBytes: 0,
            rps: 0,
            epoch: StatsEpoch.ZERO,
            seq: StatsSeq.ZERO,
            updatedAtMs: 0,
          },
        ],
      };
    }
    const router = this.routerNs.getByName(KeystoneRouterDO.nameFor(this.table));
    const wire = await router.stats(this.table, this.jurisdiction, this.colocationDepth);
    const parsed = fromWireRouterTableStats(wire);
    return {
      rootId: parsed.rootId,
      routeCount: parsed.routeCount,
      totalRows: parsed.totalRows,
      totalLiveBytes: parsed.totalLiveBytes,
      totalRps: parsed.totalRps,
      shards: parsed.shards.map((shard) => ({
        shardId: shard.shardId,
        splitKeyHex: shard.splitKey.toHex(),
        hiHex: shard.hi !== null ? shard.hi.toHex() : null,
        rightShardId: shard.rightShardId,
        status: shard.status,
        rowCount: shard.rowCount,
        liveBytes: shard.liveBytes,
        rps: shard.rps,
        epoch: shard.epoch,
        seq: shard.seq,
        updatedAtMs: shard.updatedAtMs,
      })),
    };
  }

  // Zero-copy empty-shard reclamation across the table's shard chain.
  // Retires empty non-root shards back into their left predecessor without copying any rows.
  async reclaimEmptyShards(): Promise<{ readonly reclaimedCount: number }> {
    let reclaimedCount = 0;
    let currentId: string | null = this.shardNs
      .idFromName(KeystoneShardDO.rootName(this.table))
      .toString();
    const visited = new Set<string>();

    while (currentId !== null && !visited.has(currentId)) {
      visited.add(currentId);
      const stub = this.shardNs.get(this.shardNs.idFromString(currentId));
      // Repeatedly absorb consecutive empty right siblings into `currentId`.
      for (;;) {
        const meta = await stub.meta();
        if (meta.status !== "active" && meta.status !== "merging") {
          currentId = null;
          break;
        }
        if (meta.rightShardId === null) {
          currentId = null;
          break;
        }
        const merged = await stub.mergeRightNow(this.table);
        if (merged !== null) {
          reclaimedCount += 1;
          continue;
        }
        currentId = meta.rightShardId;
        break;
      }
    }

    if (reclaimedCount > 0) {
      this.client.cache.evict();
    }
    return { reclaimedCount };
  }

  async scan(
    target: TupleKey | ScanCursorToken | string,
    options: TableScanOptions = {},
  ): Promise<TableScanResult> {
    const resolvedTarget =
      typeof target === "string" ? ScanCursor.fromBase64(ScanCursorToken.parse(target)) : target;
    const result = await this.client.scan(resolvedTarget, {
      ...(options.limit !== undefined ? { limit: options.limit } : {}),
      ...(options.direction !== undefined ? { direction: options.direction } : {}),
    });
    return {
      entries: result.entries.map((item) => ({
        key: item.key.decode(),
        value: item.value,
      })),
      cursor: result.cursor !== null ? result.cursor.toBase64() : null,
    };
  }
}
export interface KeystoneHandle {
  open(table: TableName | string, options?: OpenTableClientOptions): KeystoneTable;
}

// One-liner helper for Workers embedding KeystoneDB DOs directly without going through a Service Binding.
export function openKeystone(
  env: KeystoneServiceEnv,
  defaults?: OpenTableClientOptions,
): KeystoneHandle {
  return {
    open(table: TableName | string, options?: OpenTableClientOptions): KeystoneTable {
      return new KeystoneTable(
        env,
        TableName.parse(table),
        defaults !== undefined || options !== undefined ? { ...defaults, ...options } : undefined,
      );
    },
  };
}

// Deployable Workers RPC entrypoint. Consumer Workers bind `{ binding: "KEYSTONE", service: "keystonedb" }`
// and call `using users = env.KEYSTONE.open("users"); await users.put(...)`.
export class Keystone<
  Env extends KeystoneServiceEnv = KeystoneServiceEnv,
> extends WorkerEntrypoint<Env> {
  open(table: TableName | string, options?: OpenTableClientOptions): KeystoneTable {
    return new KeystoneTable(this.env, TableName.parse(table), options);
  }
}
