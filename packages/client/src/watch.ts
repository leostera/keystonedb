// Split-safe key/prefix subscription stream (`AsyncIterable<WatchEvent>` + `AsyncDisposable`).
// Implements the FIFO split handoff and monotonic per-key delivery protocol proved in
// `spec/keystone-watch.spock`.

import {
  Cursor,
  LamportVersion,
  OrderedTerm,
  ShardId,
  decodeTuple,
  type JsonValue,
  type TupleKey,
  type WatchEvent,
  type WatchOp,
  type WatchServerFrame,
} from "@keystonedb/shared";
import type { IsolateRouteCache } from "./route-cache.js";

export interface ShardWatchQuery {
  readonly prefixHex: string;
  readonly endHex: string | null;
  readonly afterVersion?: LamportVersion;
}

export type OpenShardWatchFn = (shardId: ShardId, query: ShardWatchQuery) => Promise<WebSocket>;

export const DEFAULT_WATCH_MAX_SHARDS = 64;
const WATCH_ATTACH_MAX_ATTEMPTS = 8;
const WATCH_ATTACH_BASE_DELAY_MS = 15;
const WATCH_ATTACH_MAX_DELAY_MS = 400;
const WATCH_READY_TIMEOUT_MS = 5_000;

export interface WatchOptions {
  readonly includeInitial?: boolean;
  readonly maxShards?: number;
  readonly signal?: AbortSignal;
}

export interface WatchStreamInit {
  readonly prefix: OrderedTerm;
  readonly endBound: Cursor | null;
  readonly cache: IsolateRouteCache;
  readonly openShardWatch: OpenShardWatchFn;
  readonly maxShards?: number;
  readonly warmRoutes?: () => Promise<void>;
  readonly initialEntries?: () => Promise<
    readonly {
      readonly key: OrderedTerm;
      readonly value: JsonValue;
      readonly expiresAtMs?: number;
    }[]
  >;
  readonly signal?: AbortSignal;
}

function isJsonValue(value: unknown): value is JsonValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "string"
  ) {
    return true;
  }
  if (Array.isArray(value)) {
    return value.every(isJsonValue);
  }
  if (typeof value === "object") {
    return Object.values(value).every(isJsonValue);
  }
  return false;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function isWatchOp(value: unknown): value is WatchOp {
  return value === "put" || value === "rm" || value === "expire";
}

function parseWatchServerFrame(raw: unknown): WatchServerFrame | null {
  let text: string;
  if (typeof raw === "string") {
    text = raw;
  } else if (raw instanceof ArrayBuffer) {
    text = new TextDecoder().decode(new Uint8Array(raw));
  } else {
    return null;
  }
  if (text === "pong") return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (!isRecord(parsed) || typeof parsed["type"] !== "string") return null;
  const shardId = parsed["shardId"];
  if (typeof shardId !== "string") return null;

  switch (parsed["type"]) {
    case "ready": {
      const loHex = parsed["loHex"];
      const hiHex = parsed["hiHex"];
      const rightShardId = "rightShardId" in parsed ? parsed["rightShardId"] : null;
      const currentVersion = parsed["currentVersion"];
      if (
        typeof loHex === "string" &&
        (hiHex === null || typeof hiHex === "string") &&
        (rightShardId === null || typeof rightShardId === "string") &&
        typeof currentVersion === "number"
      ) {
        return { type: "ready", shardId, loHex, hiHex, rightShardId, currentVersion };
      }
      return null;
    }
    case "event": {
      const keyHex = parsed["keyHex"];
      const op = parsed["op"];
      const version = parsed["version"];
      const expiresAtMs = parsed["expiresAtMs"];
      if (typeof keyHex === "string" && isWatchOp(op) && typeof version === "number") {
        const rawValue = "value" in parsed ? parsed["value"] : null;
        const value: JsonValue | null =
          rawValue === null ? null : isJsonValue(rawValue) ? rawValue : null;
        return {
          type: "event",
          shardId,
          keyHex,
          op,
          version,
          value,
          ...(typeof expiresAtMs === "number" ? { expiresAtMs } : {}),
        };
      }
      return null;
    }
    case "split": {
      const splitKeyHex = parsed["splitKeyHex"];
      const rightShardId = parsed["rightShardId"];
      const resumeVersion = parsed["resumeVersion"];
      if (
        typeof splitKeyHex === "string" &&
        typeof rightShardId === "string" &&
        typeof resumeVersion === "number"
      ) {
        return { type: "split", shardId, splitKeyHex, rightShardId, resumeVersion };
      }
      return null;
    }
    case "moved": {
      const splitKeyHex = parsed["splitKeyHex"];
      const rightShardId = parsed["rightShardId"];
      if (typeof splitKeyHex === "string" && typeof rightShardId === "string") {
        return { type: "moved", shardId, splitKeyHex, rightShardId };
      }
      return null;
    }
    case "resync_required": {
      const currentVersion = parsed["currentVersion"];
      const reason = parsed["reason"];
      const hiHex = "hiHex" in parsed ? parsed["hiHex"] : undefined;
      const rightShardId = "rightShardId" in parsed ? parsed["rightShardId"] : undefined;
      if (
        typeof currentVersion === "number" &&
        (reason === "compacted" || reason === "range_changed") &&
        (hiHex === undefined || hiHex === null || typeof hiHex === "string") &&
        (rightShardId === undefined || rightShardId === null || typeof rightShardId === "string")
      ) {
        return {
          type: "resync_required",
          shardId,
          currentVersion,
          reason,
          ...(hiHex !== undefined ? { hiHex } : {}),
          ...(rightShardId !== undefined ? { rightShardId } : {}),
        };
      }
      return null;
    }
    default:
      return null;
  }
}

function decodeKeyTerm(term: OrderedTerm): TupleKey {
  if (term.isEmpty()) return [];
  return decodeTuple(term.toBytes());
}

export function resolvePrefixBounds(prefix: TupleKey | OrderedTerm): {
  readonly prefix: OrderedTerm;
  readonly endBound: Cursor | null;
} {
  const term = prefix instanceof OrderedTerm ? prefix : OrderedTerm.encode(prefix);
  if (term.isEmpty()) {
    return { prefix: term, endBound: null };
  }
  const range = Cursor.prefixRange(term);
  return {
    prefix: term,
    endBound: range.end,
  };
}

export class KeystoneWatchStream implements AsyncIterable<WatchEvent>, AsyncDisposable {
  private readonly prefix: OrderedTerm;
  private readonly prefixHex: string;
  private readonly endBound: Cursor | null;
  private readonly endHex: string | null;
  private readonly cache: IsolateRouteCache;
  private readonly openShardWatch: OpenShardWatchFn;
  private readonly maxShards: number;
  private readonly sockets = new Map<ShardId, WebSocket>();
  private readonly attaching = new Map<ShardId, Promise<void>>();
  private readonly lastVersionByShard = new Map<ShardId, LamportVersion>();
  private readonly lastDeliveredVersionByKey = new Map<string, number>();
  private readonly queue: WatchEvent[] = [];
  private readonly waiters: Array<(result: IteratorResult<WatchEvent>) => void> = [];
  private readonly pendingHandshakes = new Set<() => void>();
  private closed = false;
  private readonly abortCleanup: (() => void) | null = null;

  private constructor(init: WatchStreamInit) {
    this.prefix = init.prefix;
    this.prefixHex = init.prefix.toHex();
    this.endBound = init.endBound;
    this.endHex = init.endBound !== null ? init.endBound.toHex() : null;
    this.cache = init.cache;
    this.openShardWatch = init.openShardWatch;
    const cap = init.maxShards ?? DEFAULT_WATCH_MAX_SHARDS;
    if (!Number.isSafeInteger(cap) || cap <= 0) {
      throw new RangeError(`subscribe() maxShards must be a positive integer, got ${cap}`);
    }
    this.maxShards = cap;

    if (init.signal !== undefined) {
      if (init.signal.aborted) {
        this.closed = true;
      } else {
        const onAbort = (): void => {
          this.close();
        };
        init.signal.addEventListener("abort", onAbort, { once: true });
        this.abortCleanup = () => {
          init.signal?.removeEventListener("abort", onAbort);
        };
      }
    }
  }

  static async open(init: WatchStreamInit): Promise<KeystoneWatchStream> {
    const stream = new KeystoneWatchStream(init);
    if (stream.closed) {
      return stream;
    }
    if (init.warmRoutes !== undefined) {
      await init.warmRoutes();
    }

    try {
      const shards = stream.overlappingShardsFromCache(init.prefix);
      await Promise.all(shards.map((shardId) => stream.attachShard(shardId)));

      if (init.initialEntries !== undefined && !stream.closed) {
        const initial = await init.initialEntries();
        if (stream.closed) {
          return stream;
        }
        for (const entry of initial) {
          const keyHex = entry.key.toHex();
          if (stream.lastDeliveredVersionByKey.has(keyHex)) {
            continue;
          }
          stream.recordDeliveredKeyVersion(keyHex, 0);
          stream.enqueue({
            type: "put",
            key: decodeKeyTerm(entry.key),
            keyTerm: entry.key,
            value: entry.value,
            version: LamportVersion.ZERO,
            ...(entry.expiresAtMs !== undefined ? { expiresAtMs: entry.expiresAtMs } : {}),
          });
        }
      }

      return stream;
    } catch (err) {
      stream.close();
      throw err;
    }
  }

  private overlappingShardsFromCache(prefixStart: OrderedTerm): ShardId[] {
    const routes = this.cache.snapshot();
    if (routes.length === 0) {
      return [this.cache.lookup(prefixStart).shardId];
    }
    const result: ShardId[] = [];
    for (let i = 0; i < routes.length; i += 1) {
      const route = routes[i];
      if (route === undefined) continue;
      const next = routes[i + 1];
      const shardHi = next !== undefined ? next.splitKey : null;
      if (shardHi !== null && shardHi.lte(prefixStart)) {
        continue;
      }
      if (this.endBound !== null && route.splitKey.gte(this.endBound)) {
        break;
      }
      result.push(route.shardId);
    }
    if (result.length === 0) {
      result.push(this.cache.lookup(prefixStart).shardId);
    }
    return result;
  }

  private recordDeliveredKeyVersion(keyHex: string, version: number): void {
    if (this.lastDeliveredVersionByKey.has(keyHex)) {
      this.lastDeliveredVersionByKey.delete(keyHex);
    }
    this.lastDeliveredVersionByKey.set(keyHex, version);
    if (this.lastDeliveredVersionByKey.size > 65_536) {
      const oldest = this.lastDeliveredVersionByKey.keys().next().value;
      if (oldest !== undefined) {
        this.lastDeliveredVersionByKey.delete(oldest);
      }
    }
  }

  private enqueue(event: WatchEvent): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter({ value: event, done: false });
      return;
    }
    this.queue.push(event);
  }

  private attachShard(shardId: ShardId, afterVersion?: LamportVersion): Promise<void> {
    if (this.closed || this.sockets.has(shardId)) {
      return Promise.resolve();
    }
    const inFlight = this.attaching.get(shardId);
    if (inFlight !== undefined) {
      return inFlight;
    }
    if (this.sockets.size + this.attaching.size >= this.maxShards) {
      this.enqueue({
        type: "resync_required",
        shardId,
        currentVersion: afterVersion ?? LamportVersion.ZERO,
        reason: "range_changed",
      });
      return Promise.resolve();
    }

    const promise = this.attachShardWithRetry(shardId, afterVersion).finally(() => {
      if (this.attaching.get(shardId) === promise) {
        this.attaching.delete(shardId);
      }
    });
    this.attaching.set(shardId, promise);
    return promise;
  }

  private async attachShardWithRetry(
    shardId: ShardId,
    afterVersion?: LamportVersion,
  ): Promise<void> {
    for (let attempt = 0; attempt < WATCH_ATTACH_MAX_ATTEMPTS; attempt += 1) {
      if (this.closed || this.sockets.has(shardId)) return;
      try {
        await this.attachShardOnce(shardId, afterVersion);
        return;
      } catch {
        if (this.closed || attempt + 1 >= WATCH_ATTACH_MAX_ATTEMPTS) {
          if (!this.closed) {
            this.enqueue({
              type: "resync_required",
              shardId,
              currentVersion: afterVersion ?? LamportVersion.ZERO,
              reason: "range_changed",
            });
          }
          return;
        }
        const delayMs = Math.min(
          WATCH_ATTACH_MAX_DELAY_MS,
          WATCH_ATTACH_BASE_DELAY_MS * 2 ** attempt,
        );
        await new Promise<void>((resolve) => setTimeout(resolve, delayMs));
      }
    }
  }

  private async attachShardOnce(shardId: ShardId, afterVersion?: LamportVersion): Promise<void> {
    const ws = await this.openShardWatch(shardId, {
      prefixHex: this.prefixHex,
      endHex: this.endHex,
      ...(afterVersion !== undefined ? { afterVersion } : {}),
    });
    if (this.closed) {
      try {
        ws.close(1000, "closed");
      } catch {
        // Ignore already-closed sockets.
      }
      return;
    }

    let settled = false;
    let resolveHandshake: ((next?: Promise<void>) => void) | null = null;
    let rejectHandshake: ((err: Error) => void) | null = null;
    let readyTimer: ReturnType<typeof setTimeout> | null = null;

    const clearReadyTimer = (): void => {
      if (readyTimer !== null) {
        clearTimeout(readyTimer);
        readyTimer = null;
      }
      this.pendingHandshakes.delete(cancelOnClose);
    };

    const cancelOnClose = (): void => {
      if (settled) return;
      settled = true;
      clearReadyTimer();
      resolveHandshake?.(undefined);
    };

    const failHandshake = (reason: string): void => {
      if (settled) return;
      settled = true;
      clearReadyTimer();
      if (this.sockets.get(shardId) === ws) {
        this.sockets.delete(shardId);
      }
      try {
        ws.close(1011, reason);
      } catch {
        // Ignore already-closed sockets.
      }
      rejectHandshake?.(new Error(`Watch shard ${shardId} handshake failed: ${reason}`));
    };

    const handshakePromise = new Promise<void>((resolve, reject) => {
      resolveHandshake = (next) => {
        resolve(next);
      };
      rejectHandshake = reject;
    });

    this.pendingHandshakes.add(cancelOnClose);
    readyTimer = setTimeout(() => {
      failHandshake("ready-timeout");
    }, WATCH_READY_TIMEOUT_MS);

    this.sockets.set(shardId, ws);

    ws.addEventListener("message", (event) => {
      if (this.closed) return;
      const frame = parseWatchServerFrame(event.data);
      if (frame === null) return;
      const isHandshakeFrame =
        frame.type === "ready" || frame.type === "moved" || frame.type === "resync_required";
      if (isHandshakeFrame && !settled) {
        // Mark settled BEFORE handleFrame() so synchronous detachShard()->ws.close()
        // on MOVED/pruned shards cannot trip failHandshake("closed-before-ready").
        settled = true;
        clearReadyTimer();
        const chained = this.handleFrame(shardId, frame, afterVersion);
        resolveHandshake?.(chained);
        return;
      }
      void this.handleFrame(shardId, frame, afterVersion);
    });

    const scheduleReconnect = (): void => {
      if (this.closed) return;
      const inFlight = this.attaching.get(shardId);
      if (inFlight !== undefined) {
        // Socket closed right after ready/resync_required before attachShard's finally() cleared
        // `attaching`: wait for inFlight cleanup so reconnect is never coalesced & dropped.
        void inFlight.finally(() => {
          if (!this.closed && !this.sockets.has(shardId)) {
            const latest = this.lastVersionByShard.get(shardId) ?? afterVersion;
            void this.attachShard(shardId, latest);
          }
        });
        return;
      }
      const resumeFrom = this.lastVersionByShard.get(shardId) ?? afterVersion;
      void this.attachShard(shardId, resumeFrom);
    };

    ws.addEventListener("close", () => {
      if (!settled) {
        failHandshake("closed-before-ready");
        return;
      }
      if (this.sockets.get(shardId) === ws) {
        this.sockets.delete(shardId);
        scheduleReconnect();
      }
    });

    ws.addEventListener("error", () => {
      if (!settled) {
        failHandshake("error-before-ready");
        return;
      }
      if (this.sockets.get(shardId) === ws) {
        this.sockets.delete(shardId);
        scheduleReconnect();
      }
    });

    // Cloudflare WebSockets returned by stub.fetch() require accept() before messages flow.
    if ("accept" in ws && typeof ws.accept === "function") {
      ws.accept();
    }

    await handshakePromise;
  }

  private detachShard(shardId: ShardId, reason: string): void {
    const oldWs = this.sockets.get(shardId);
    this.sockets.delete(shardId);
    if (oldWs !== undefined) {
      try {
        oldWs.close(1000, reason);
      } catch {
        // Ignore already-closed sockets.
      }
    }
  }

  private handleFrame(
    shardId: ShardId,
    frame: WatchServerFrame,
    attachAfterVersion?: LamportVersion,
  ): Promise<void> | undefined {
    switch (frame.type) {
      case "ready": {
        this.lastVersionByShard.set(shardId, LamportVersion.parse(frame.currentVersion));
        // B-link sibling chase for cold-cache multi-shard attach: if this shard already
        // has a right sibling overlapping our prefix, attach to it before handshake completes.
        if (frame.hiHex !== null && frame.rightShardId !== null) {
          const hi = OrderedTerm.fromHex(frame.hiHex);
          const rightShardId = ShardId.parse(frame.rightShardId);
          this.cache.learn(hi, rightShardId);
          let nextAttach: Promise<void> | undefined;
          if (this.endBound === null || hi.lt(this.endBound)) {
            // Never forward shard L's independent post-split Lamport clock onto an unobserved
            // sibling R: use R's own known cursor, or 0 during reconnect so R replays or resyncs.
            const rightAfter =
              attachAfterVersion !== undefined
                ? (this.lastVersionByShard.get(rightShardId) ?? LamportVersion.ZERO)
                : undefined;
            nextAttach = this.attachShard(rightShardId, rightAfter);
          }
          if (this.prefix.gte(hi)) {
            this.detachShard(shardId, "moved");
          }
          return nextAttach;
        }
        return undefined;
      }
      case "event": {
        const version = LamportVersion.parse(frame.version);
        const prevShardVer = this.lastVersionByShard.get(shardId);
        if (prevShardVer === undefined || version > prevShardVer) {
          this.lastVersionByShard.set(shardId, version);
        }
        const prevVer = this.lastDeliveredVersionByKey.get(frame.keyHex);
        if (prevVer !== undefined && frame.version <= prevVer) {
          return undefined;
        }
        this.recordDeliveredKeyVersion(frame.keyHex, frame.version);
        const keyTerm = OrderedTerm.fromHex(frame.keyHex);
        const key = decodeKeyTerm(keyTerm);
        if (frame.op === "put") {
          this.enqueue({
            type: "put",
            key,
            keyTerm,
            value: frame.value,
            version,
            ...(frame.expiresAtMs !== undefined ? { expiresAtMs: frame.expiresAtMs } : {}),
          });
        } else {
          this.enqueue({
            type: frame.op,
            key,
            keyTerm,
            value: undefined,
            version,
          });
        }
        return undefined;
      }
      case "split": {
        const splitKey = OrderedTerm.fromHex(frame.splitKeyHex);
        const rightShardId = ShardId.parse(frame.rightShardId);
        const resumeVersion = LamportVersion.parse(frame.resumeVersion);
        this.cache.learn(splitKey, rightShardId);
        if (this.endBound === null || splitKey.lt(this.endBound)) {
          void this.attachShard(rightShardId, resumeVersion);
        }
        // If our watched prefix moved entirely to the right half, prune the left socket immediately.
        if (this.prefix.gte(splitKey)) {
          this.detachShard(shardId, "split-pruned");
        }
        return undefined;
      }
      case "moved": {
        const splitKey = OrderedTerm.fromHex(frame.splitKeyHex);
        const rightShardId = ShardId.parse(frame.rightShardId);
        this.cache.learn(splitKey, rightShardId);
        this.detachShard(shardId, "moved");
        const rightAfter =
          attachAfterVersion !== undefined
            ? (this.lastVersionByShard.get(rightShardId) ?? LamportVersion.ZERO)
            : undefined;
        return this.attachShard(rightShardId, rightAfter);
      }
      case "resync_required": {
        const currentVersion = LamportVersion.parse(frame.currentVersion);
        // Advance shard resume cursor so future socket reconnects resume from currentVersion
        // instead of re-sending the stale compacted afterVersion in an infinite loop.
        this.lastVersionByShard.set(shardId, currentVersion);
        this.enqueue({
          type: "resync_required",
          shardId: ShardId.parse(frame.shardId),
          currentVersion,
          reason: frame.reason,
        });
        // If this shard also split while the watcher was disconnected and its watch log compacted,
        // chase the right sibling now so future events on R are never silently dropped after resync!
        if (
          frame.hiHex !== undefined &&
          frame.hiHex !== null &&
          frame.rightShardId !== undefined &&
          frame.rightShardId !== null
        ) {
          const hi = OrderedTerm.fromHex(frame.hiHex);
          const rightShardId = ShardId.parse(frame.rightShardId);
          this.cache.learn(hi, rightShardId);
          let nextAttach: Promise<void> | undefined;
          if (this.endBound === null || hi.lt(this.endBound)) {
            const rightAfter =
              attachAfterVersion !== undefined
                ? (this.lastVersionByShard.get(rightShardId) ?? LamportVersion.ZERO)
                : undefined;
            nextAttach = this.attachShard(rightShardId, rightAfter);
          }
          if (this.prefix.gte(hi)) {
            this.detachShard(shardId, "moved");
          }
          return nextAttach;
        }
        return undefined;
      }
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.abortCleanup?.();
    for (const cancel of this.pendingHandshakes) {
      cancel();
    }
    this.pendingHandshakes.clear();
    for (const ws of this.sockets.values()) {
      try {
        ws.close(1000, "unsubscribe");
      } catch {
        // Ignore already-closed sockets.
      }
    }
    this.sockets.clear();
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift();
      waiter?.({ value: undefined, done: true });
    }
  }

  next(): Promise<IteratorResult<WatchEvent>> {
    const queued = this.queue.shift();
    if (queued !== undefined) {
      return Promise.resolve({ value: queued, done: false });
    }
    if (this.closed) {
      return Promise.resolve({ value: undefined, done: true });
    }
    return new Promise((resolve) => {
      this.waiters.push(resolve);
    });
  }

  [Symbol.dispose](): void {
    this.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<WatchEvent> {
    return {
      next: (): Promise<IteratorResult<WatchEvent>> => this.next(),
      return: (): Promise<IteratorResult<WatchEvent>> => {
        this.close();
        return Promise.resolve({ value: undefined, done: true });
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }
}

// Structured-cloneable watch event shape safe to send across Cloudflare Workers RPC boundaries
// (replaces the `OrderedTerm` class instance with plain `keyHex`).
export type RpcWatchEvent =
  | {
      readonly type: "put";
      readonly key: TupleKey;
      readonly keyHex: string;
      readonly value: JsonValue;
      readonly version: LamportVersion;
      readonly expiresAtMs?: number;
    }
  | {
      readonly type: "rm" | "expire";
      readonly key: TupleKey;
      readonly keyHex: string;
      readonly value: undefined;
      readonly version: LamportVersion;
    }
  | {
      readonly type: "resync_required";
      readonly shardId: ShardId;
      readonly currentVersion: LamportVersion;
      readonly reason: "compacted" | "range_changed";
    };

export type RpcWatchNextResult =
  | { readonly done: false; readonly value: RpcWatchEvent }
  | { readonly done: true; readonly value: undefined };

export interface RpcWatchHandleLike {
  next(): Promise<RpcWatchNextResult>;
  close(): void | Promise<void>;
}

export function toRpcWatchEvent(event: WatchEvent): RpcWatchEvent {
  if (event.type === "resync_required") {
    return {
      type: "resync_required",
      shardId: event.shardId,
      currentVersion: event.currentVersion,
      reason: event.reason,
    };
  }
  if (event.type === "put") {
    return {
      type: "put",
      key: event.key,
      keyHex: event.keyTerm.toHex(),
      value: event.value,
      version: event.version,
      ...(event.expiresAtMs !== undefined ? { expiresAtMs: event.expiresAtMs } : {}),
    };
  }
  return {
    type: event.type,
    key: event.key,
    keyHex: event.keyTerm.toHex(),
    value: undefined,
    version: event.version,
  };
}

// Adapts an RPC `KeystoneWatchHandle` returned by `env.KEYSTONE.open(table).subscribe(...)`
// into a standard `AsyncIterable<RpcWatchEvent> & AsyncDisposable` for `for await` loops.
export function iterateWatch(
  handle: RpcWatchHandleLike,
): AsyncIterableIterator<RpcWatchEvent> & AsyncDisposable {
  let closed = false;
  const finish = async (): Promise<void> => {
    if (closed) return;
    closed = true;
    await handle.close();
  };
  return {
    async next(): Promise<IteratorResult<RpcWatchEvent>> {
      if (closed) return { value: undefined, done: true };
      const res = await handle.next();
      if (res.done) {
        closed = true;
        return { value: undefined, done: true };
      }
      return { value: res.value, done: false };
    },
    async return(): Promise<IteratorResult<RpcWatchEvent>> {
      await finish();
      return { value: undefined, done: true };
    },
    async [Symbol.asyncDispose](): Promise<void> {
      await finish();
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}
