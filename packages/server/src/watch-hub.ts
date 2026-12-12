// Split-safe, hibernation-aware WebSocket dispatch hub for a single KeystoneShardDO.
//
// Design goals (motivated by 32k-socket DO telemetry):
// 1. Zero-wake keep-alives via `setWebSocketAutoResponse("ping", "pong")`.
// 2. Serialize WebSocket attachment ONCE on connect/replay — never on hot-path `broadcastEvent()`
//    (`version_clock` is strictly monotonic, so any post-hibernation event is guaranteed > initial `lastVersion`).
// 3. O(depth) in-memory prefix-bucket dispatch rebuilt lazily on wake from hibernation:
//    - 32,000 sockets watching disjoint keys on one shard -> O(1) Map lookup per `put()`,
//      zero `deserializeAttachment()`, zero `fromHex()`, and lazy single `JSON.stringify()`
//      only when at least one subscriber matches.

import {
  Cursor,
  LamportVersion,
  OrderedTerm,
  ShardId,
  decodeTuple,
  prefixRange,
  type TupleKey,
  type WatchLogEntry,
  type WatchServerFrame,
} from "@keystonedb/shared";

export const WATCH_SOCKET_TAG = "keystone:watch";

export interface WatchSocketAttachment {
  readonly prefixHex: string;
  readonly endHex: string | null;
  readonly lastVersion: number;
}

interface ActiveWatchSub {
  readonly ws: WebSocket;
  readonly prefixHex: string;
  readonly prefix: OrderedTerm;
  readonly end: Cursor | null;
  // Non-null when this subscription represents a canonical tuple prefix of depth `tupleDepth`
  // (so it lives in `byPrefixHex` instead of linear `rawWatchers`).
  readonly tupleDepth: number | null;
  lastVersion: number;
}

function isWatchSocketAttachment(value: unknown): value is WatchSocketAttachment {
  if (typeof value !== "object" || value === null) return false;
  if (!("prefixHex" in value) || typeof value.prefixHex !== "string") return false;
  if (!("endHex" in value) || (value.endHex !== null && typeof value.endHex !== "string")) {
    return false;
  }
  if (!("lastVersion" in value) || typeof value.lastVersion !== "number") return false;
  return true;
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i += 1) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function classifyTuplePrefixDepth(prefix: OrderedTerm, end: Cursor | null): number | null {
  if (prefix.isEmpty()) {
    return end === null ? 0 : null;
  }
  try {
    const decoded = decodeTuple(prefix.toBytes());
    const expectedEnd = prefixRange(decoded).end;
    if (expectedEnd === null) {
      return end === null ? decoded.length : null;
    }
    if (end === null || !bytesEqual(end.toBytes(), expectedEnd)) {
      return null;
    }
    return decoded.length;
  } catch {
    return null;
  }
}

function keyMatchesRange(key: OrderedTerm, prefix: OrderedTerm, end: Cursor | null): boolean {
  if (key.lt(prefix)) return false;
  if (end === null) return true;
  return key.lt(end);
}

export type WatchHubContext = Pick<
  DurableObjectState,
  "id" | "acceptWebSocket" | "getWebSockets" | "setWebSocketAutoResponse"
>;

export class ShardWatchHub {
  private readonly ctx: WatchHubContext;
  private hydrated = false;
  private readonly bySocket = new Map<WebSocket, ActiveWatchSub>();
  private readonly byPrefixHex = new Map<string, Set<ActiveWatchSub>>();
  private readonly depthCounts = new Map<number, number>();
  private readonly rawWatchers = new Set<ActiveWatchSub>();

  constructor(ctx: WatchHubContext) {
    this.ctx = ctx;
    // Answer keep-alive pings in the runtime without waking a hibernated shard DO.
    if (
      typeof this.ctx.setWebSocketAutoResponse === "function" &&
      typeof WebSocketRequestResponsePair === "function"
    ) {
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    }
  }

  activeCount(): number {
    this.ensureHydrated();
    return this.bySocket.size;
  }

  rawWatcherCount(): number {
    this.ensureHydrated();
    return this.rawWatchers.size;
  }

  sendFrame(ws: WebSocket, frame: WatchServerFrame): boolean {
    try {
      ws.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  }

  // Register an accepted server WebSocket in both hibernation storage (once) and the
  // in-memory dispatch index.
  register(ws: WebSocket, attachment: WatchSocketAttachment): void {
    this.ensureHydrated();
    ws.serializeAttachment(attachment);
    this.indexSocket(ws, attachment);
  }

  remove(ws: WebSocket): void {
    const existing = this.bySocket.get(ws);
    if (existing === undefined) return;
    this.bySocket.delete(ws);
    if (existing.tupleDepth !== null) {
      const bucket = this.byPrefixHex.get(existing.prefixHex);
      if (bucket !== undefined) {
        bucket.delete(existing);
        if (bucket.size === 0) {
          this.byPrefixHex.delete(existing.prefixHex);
        }
      }
      const prevCount = this.depthCounts.get(existing.tupleDepth) ?? 0;
      if (prevCount <= 1) {
        this.depthCounts.delete(existing.tupleDepth);
      } else {
        this.depthCounts.set(existing.tupleDepth, prevCount - 1);
      }
    } else {
      this.rawWatchers.delete(existing);
    }
  }

  handleMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    if (typeof message === "string" && message === "ping") {
      try {
        ws.send("pong");
      } catch {
        this.remove(ws);
      }
    }
  }

  handleClose(ws: WebSocket, code: number, reason: string): void {
    this.remove(ws);
    try {
      ws.close(code, reason);
    } catch {
      // Already closed.
    }
  }

  handleError(ws: WebSocket): void {
    this.remove(ws);
    try {
      ws.close(1011, "error");
    } catch {
      // Already closed.
    }
  }

  broadcastEvent(entry: WatchLogEntry): void {
    this.ensureHydrated();
    if (this.bySocket.size === 0) return;

    const keyHex = entry.key.toHex();
    let serialized: string | null = null;
    const ensureSerialized = (): string => {
      if (serialized === null) {
        const frame: WatchServerFrame = {
          type: "event",
          shardId: this.ctx.id.toString(),
          keyHex,
          op: entry.op,
          version: entry.version,
          value: entry.value !== null ? entry.value.decode() : null,
          ...(entry.expiresAtMs !== null ? { expiresAtMs: entry.expiresAtMs } : {}),
        };
        serialized = JSON.stringify(frame);
      }
      return serialized;
    };

    const deliverBucket = (bucket: Set<ActiveWatchSub> | undefined): void => {
      if (bucket === undefined || bucket.size === 0) return;
      let dead: WebSocket[] | null = null;
      for (const sub of bucket) {
        if (entry.version <= sub.lastVersion) continue;
        try {
          sub.ws.send(ensureSerialized());
          sub.lastVersion = entry.version;
        } catch {
          if (dead === null) dead = [];
          dead.push(sub.ws);
        }
      }
      if (dead !== null) {
        for (const ws of dead) {
          this.remove(ws);
        }
      }
    };

    // 1. Root [] watchers (depth 0)
    if (this.depthCounts.has(0)) {
      deliverBucket(this.byPrefixHex.get(""));
    }

    // 2. Exact-key watchers (O(1) direct lookup without decoding the tuple!)
    if (keyHex.length > 0) {
      deliverBucket(this.byPrefixHex.get(keyHex));
    }

    // 3. Intermediate tuple-prefix watchers (only decode when non-root, non-exact depths exist)
    if (this.hasIntermediatePrefixDepths()) {
      let decoded: TupleKey | null = null;
      try {
        decoded = decodeTuple(entry.key.toBytes());
      } catch {
        decoded = null;
      }
      if (decoded !== null && decoded.length > 1) {
        for (let depth = 1; depth < decoded.length; depth += 1) {
          if (!this.depthCounts.has(depth)) continue;
          const prefixHex = OrderedTerm.encode(decoded.slice(0, depth)).toHex();
          deliverBucket(this.byPrefixHex.get(prefixHex));
        }
      }
    }

    // 4. Fallback for arbitrary non-tuple byte-range subscriptions
    if (this.rawWatchers.size > 0) {
      let dead: WebSocket[] | null = null;
      for (const sub of this.rawWatchers) {
        if (entry.version <= sub.lastVersion) continue;
        if (!keyMatchesRange(entry.key, sub.prefix, sub.end)) continue;
        try {
          sub.ws.send(ensureSerialized());
          sub.lastVersion = entry.version;
        } catch {
          if (dead === null) dead = [];
          dead.push(sub.ws);
        }
      }
      if (dead !== null) {
        for (const ws of dead) {
          this.remove(ws);
        }
      }
    }
  }

  broadcastSplit(
    splitKey: OrderedTerm,
    rightShardId: ShardId,
    resumeVersion: LamportVersion,
  ): void {
    this.ensureHydrated();
    if (this.bySocket.size === 0) return;

    const frame: WatchServerFrame = {
      type: "split",
      shardId: this.ctx.id.toString(),
      splitKeyHex: splitKey.toHex(),
      rightShardId,
      resumeVersion,
    };
    const serialized = JSON.stringify(frame);

    let dead: WebSocket[] | null = null;
    for (const sub of this.bySocket.values()) {
      if (sub.end !== null && !splitKey.lt(sub.end)) {
        continue;
      }
      try {
        sub.ws.send(serialized);
      } catch {
        if (dead === null) dead = [];
        dead.push(sub.ws);
      }
    }
    if (dead !== null) {
      for (const ws of dead) {
        this.remove(ws);
      }
    }
  }

  private hasIntermediatePrefixDepths(): boolean {
    for (const depth of this.depthCounts.keys()) {
      if (depth > 0) return true;
    }
    return false;
  }

  private ensureHydrated(): void {
    if (this.hydrated) return;
    this.hydrated = true;
    const sockets = this.ctx.getWebSockets(WATCH_SOCKET_TAG);
    for (const ws of sockets) {
      const att = ws.deserializeAttachment();
      if (!isWatchSocketAttachment(att)) continue;
      this.indexSocket(ws, att);
    }
  }

  private indexSocket(ws: WebSocket, att: WatchSocketAttachment): void {
    if (this.bySocket.has(ws)) {
      this.remove(ws);
    }
    const prefix =
      att.prefixHex.length > 0 ? OrderedTerm.fromHex(att.prefixHex) : OrderedTerm.EMPTY;
    const end = att.endHex !== null ? Cursor.fromHex(att.endHex) : null;
    const tupleDepth = classifyTuplePrefixDepth(prefix, end);
    const sub: ActiveWatchSub = {
      ws,
      prefixHex: att.prefixHex,
      prefix,
      end,
      tupleDepth,
      lastVersion: att.lastVersion,
    };
    this.bySocket.set(ws, sub);
    if (tupleDepth !== null) {
      let bucket = this.byPrefixHex.get(att.prefixHex);
      if (bucket === undefined) {
        bucket = new Set<ActiveWatchSub>();
        this.byPrefixHex.set(att.prefixHex, bucket);
      }
      bucket.add(sub);
      this.depthCounts.set(tupleDepth, (this.depthCounts.get(tupleDepth) ?? 0) + 1);
    } else {
      this.rawWatchers.add(sub);
    }
  }
}
