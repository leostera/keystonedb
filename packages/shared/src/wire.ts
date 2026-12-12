// Structured-cloneable wire DTOs and boundary converters for Durable Object RPC.
//
// Cloudflare Workers RPC strips class prototypes across DO boundaries, so wire
// payloads travel as plain records + Uint8Array and are parsed back into
// `OrderedTerm`, `Cursor`, and `EncodedValue` immediately at the boundary.

import {
  Jurisdiction,
  LamportVersion,
  OutboxSeq,
  ShardId,
  StatsEpoch,
  StatsSeq,
} from "./brands.js";
import { EncodedValue } from "./json-value.js";
import { Cursor, OrderedTerm } from "./term.js";
import type {
  KvEntry,
  OutboxEntry,
  OutboxOp,
  OverloadReason,
  RouteEntry,
  RouterShardSummary,
  RouterTableStats,
  ShardCountRangeResult,
  ShardGetResult,
  ShardMeta,
  ShardPutResult,
  ShardRmResult,
  ShardScanPageResult,
  ShardStatsReport,
  ShardStatus,
  SplitCopyPayload,
  SplitNotice,
} from "./types.js";

export interface WireKvEntry {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  readonly expiresAtMs?: number | null;
}

export interface WireBatchPutEntry {
  readonly key: Uint8Array;
  readonly value: Uint8Array;
  readonly expected?: Uint8Array | null;
  readonly recordOutbox?: boolean;
  readonly expiresAtMs?: number | null;
}

export interface WireSplitIntent {
  readonly mid: Uint8Array;
  readonly rightShardId: string;
}

export interface WireShardMeta {
  readonly status: ShardStatus;
  readonly lo: Uint8Array;
  readonly hi: Uint8Array | null;
  readonly rightShardId: string | null;
  readonly split: WireSplitIntent | null;
}

export interface WireOutboxEntry {
  readonly seq: number;
  readonly key: Uint8Array;
  readonly op: OutboxOp;
  readonly version: number;
  readonly value: Uint8Array | null;
}

export interface WireSplitCopyPayload {
  readonly lo: Uint8Array;
  readonly hi: Uint8Array | null;
  readonly rightShardId: string | null;
  readonly entries: readonly WireKvEntry[];
  readonly jurisdiction?: string | null;
  readonly versionClock?: number;
  readonly outboxEnabled?: boolean;
  readonly outbox?: readonly WireOutboxEntry[];
}

export type WireOverloadedResult = {
  readonly ok: false;
  readonly code: "OVERLOADED";
  readonly reason: OverloadReason;
  readonly retryAfterMs: number;
};

export type WirePutResult =
  | {
      readonly ok: true;
      readonly swapped: boolean;
      readonly value: Uint8Array | null;
      readonly previous: Uint8Array | null;
      readonly version?: number;
      readonly expiresAtMs?: number;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: Uint8Array;
      readonly rightShardId: string;
    }
  | { readonly ok: false; readonly code: "RETRY" }
  | WireOverloadedResult;

export type WireRmResult =
  | {
      readonly ok: true;
      readonly deleted: boolean;
      readonly previous: Uint8Array | null;
      readonly version?: number;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: Uint8Array;
      readonly rightShardId: string;
    }
  | { readonly ok: false; readonly code: "RETRY" }
  | WireOverloadedResult;

export type WireGetResult =
  | {
      readonly ok: true;
      readonly found: true;
      readonly value: Uint8Array;
      readonly expiresAtMs?: number;
    }
  | { readonly ok: true; readonly found: false }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: Uint8Array;
      readonly rightShardId: string;
    }
  | WireOverloadedResult;

export type WireScanPageResult =
  | {
      readonly ok: true;
      readonly entries: readonly WireKvEntry[];
      readonly nextCursor: Uint8Array | null;
      readonly nextShardId: string | null;
      readonly shardLo: Uint8Array;
      readonly shardHi: Uint8Array | null;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: Uint8Array;
      readonly rightShardId: string;
    }
  | WireOverloadedResult;

export type WireCountRangeResult =
  | {
      readonly ok: true;
      readonly count: number;
      readonly nextCursor: Uint8Array | null;
      readonly nextShardId: string | null;
      readonly shardHi: Uint8Array | null;
    }
  | {
      readonly ok: false;
      readonly code: "MOVED";
      readonly splitKey: Uint8Array;
      readonly rightShardId: string;
    }
  | WireOverloadedResult;

export interface WireShardStatsReport {
  readonly shardId: string;
  readonly lo: Uint8Array;
  readonly hi: Uint8Array | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: number;
  readonly seq: number;
  readonly updatedAtMs: number;
}

export interface WireRouterShardSummary {
  readonly shardId: string;
  readonly splitKey: Uint8Array;
  readonly hi: Uint8Array | null;
  readonly rightShardId: string | null;
  readonly status: ShardStatus;
  readonly rowCount: number;
  readonly liveBytes: number;
  readonly rps: number;
  readonly epoch: number;
  readonly seq: number;
  readonly updatedAtMs: number;
}

export interface WireRouterTableStats {
  readonly rootId: string;
  readonly routeCount: number;
  readonly totalRows: number;
  readonly totalLiveBytes: number;
  readonly totalRps: number;
  readonly shards: readonly WireRouterShardSummary[];
}

export interface WireRouteEntry {
  readonly splitKey: Uint8Array;
  readonly shardId: string;
}

export interface WireSplitNotice {
  readonly splitKey: Uint8Array;
  readonly rightShardId: string;
  readonly leftStats?: WireShardStatsReport;
  readonly rightStats?: WireShardStatsReport;
}

export function toWireKvEntry(entry: KvEntry): WireKvEntry {
  return {
    key: entry.key.toBytes(),
    value: entry.value.toBytes(),
    ...(entry.expiresAtMs !== undefined && entry.expiresAtMs !== null
      ? { expiresAtMs: entry.expiresAtMs }
      : {}),
  };
}

export function fromWireKvEntry(entry: WireKvEntry): KvEntry {
  return {
    key: OrderedTerm.parse(entry.key),
    value: EncodedValue.parse(entry.value),
    ...(entry.expiresAtMs !== undefined && entry.expiresAtMs !== null
      ? { expiresAtMs: entry.expiresAtMs }
      : {}),
  };
}

export function toWireShardMeta(meta: ShardMeta): WireShardMeta {
  return {
    status: meta.status,
    lo: meta.lo.toBytes(),
    hi: meta.hi !== null ? meta.hi.toBytes() : null,
    rightShardId: meta.rightShardId,
    split:
      meta.split !== null
        ? { mid: meta.split.mid.toBytes(), rightShardId: meta.split.rightShardId }
        : null,
  };
}

export function toWireOutboxEntry(entry: OutboxEntry): WireOutboxEntry {
  return {
    seq: entry.seq,
    key: entry.key.toBytes(),
    op: entry.op,
    version: entry.version,
    value: entry.value !== null ? entry.value.toBytes() : null,
  };
}

export function fromWireOutboxEntry(entry: WireOutboxEntry): OutboxEntry {
  return {
    seq: OutboxSeq.parse(entry.seq),
    key: OrderedTerm.parse(entry.key),
    op: entry.op,
    version: LamportVersion.parse(entry.version),
    value: entry.value !== null ? EncodedValue.parse(entry.value) : null,
  };
}

export function toWireSplitCopyPayload(payload: SplitCopyPayload): WireSplitCopyPayload {
  return {
    lo: payload.lo.toBytes(),
    hi: payload.hi !== null ? payload.hi.toBytes() : null,
    rightShardId: payload.rightShardId,
    entries: payload.entries.map(toWireKvEntry),
    ...(payload.jurisdiction !== undefined ? { jurisdiction: payload.jurisdiction } : {}),
    ...(payload.versionClock !== undefined ? { versionClock: payload.versionClock } : {}),
    ...(payload.outboxEnabled !== undefined ? { outboxEnabled: payload.outboxEnabled } : {}),
    ...(payload.outbox !== undefined ? { outbox: payload.outbox.map(toWireOutboxEntry) } : {}),
  };
}

export function fromWireSplitCopyPayload(payload: WireSplitCopyPayload): SplitCopyPayload {
  return {
    lo: OrderedTerm.parse(payload.lo),
    hi: payload.hi !== null ? OrderedTerm.parse(payload.hi) : null,
    rightShardId: payload.rightShardId !== null ? ShardId.parse(payload.rightShardId) : null,
    entries: payload.entries.map(fromWireKvEntry),
    ...(payload.jurisdiction !== undefined
      ? { jurisdiction: Jurisdiction.parseNullable(payload.jurisdiction) }
      : {}),
    ...(payload.versionClock !== undefined
      ? { versionClock: LamportVersion.parse(payload.versionClock) }
      : {}),
    ...(payload.outboxEnabled !== undefined ? { outboxEnabled: payload.outboxEnabled } : {}),
    ...(payload.outbox !== undefined ? { outbox: payload.outbox.map(fromWireOutboxEntry) } : {}),
  };
}

export function toWirePutResult(result: ShardPutResult): WirePutResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: result.splitKey.toBytes(),
        rightShardId: result.rightShardId,
      };
    }
    return result;
  }
  return {
    ok: true,
    swapped: result.swapped,
    value: result.value !== null ? result.value.toBytes() : null,
    previous: result.previous !== null ? result.previous.toBytes() : null,
    ...(result.version !== undefined ? { version: result.version } : {}),
    ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
  };
}

export function fromWirePutResult(result: WirePutResult): ShardPutResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: OrderedTerm.parse(result.splitKey),
        rightShardId: ShardId.parse(result.rightShardId),
      };
    }
    return result;
  }
  return {
    ok: true,
    swapped: result.swapped,
    value: result.value !== null ? EncodedValue.parse(result.value) : null,
    previous: result.previous !== null ? EncodedValue.parse(result.previous) : null,
    ...(result.version !== undefined ? { version: LamportVersion.parse(result.version) } : {}),
    ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
  };
}

export function toWireRmResult(result: ShardRmResult): WireRmResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: result.splitKey.toBytes(),
        rightShardId: result.rightShardId,
      };
    }
    return result;
  }
  return {
    ok: true,
    deleted: result.deleted,
    previous: result.previous !== null ? result.previous.toBytes() : null,
    ...(result.version !== undefined ? { version: result.version } : {}),
  };
}

export function fromWireRmResult(result: WireRmResult): ShardRmResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: OrderedTerm.parse(result.splitKey),
        rightShardId: ShardId.parse(result.rightShardId),
      };
    }
    return result;
  }
  return {
    ok: true,
    deleted: result.deleted,
    previous: result.previous !== null ? EncodedValue.parse(result.previous) : null,
    ...(result.version !== undefined ? { version: LamportVersion.parse(result.version) } : {}),
  };
}

export function toWireGetResult(result: ShardGetResult): WireGetResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: result.splitKey.toBytes(),
        rightShardId: result.rightShardId,
      };
    }
    return result;
  }
  if (!result.found) return result;
  return {
    ok: true,
    found: true,
    value: result.value.toBytes(),
    ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
  };
}

export function fromWireGetResult(result: WireGetResult): ShardGetResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: OrderedTerm.parse(result.splitKey),
        rightShardId: ShardId.parse(result.rightShardId),
      };
    }
    return result;
  }
  if (!result.found) return result;
  return {
    ok: true,
    found: true,
    value: EncodedValue.parse(result.value),
    ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
  };
}

export function toWireScanPageResult(result: ShardScanPageResult): WireScanPageResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: result.splitKey.toBytes(),
        rightShardId: result.rightShardId,
      };
    }
    return result;
  }
  return {
    ok: true,
    entries: result.entries.map(toWireKvEntry),
    nextCursor: result.nextCursor !== null ? result.nextCursor.toBytes() : null,
    nextShardId: result.nextShardId,
    shardLo: result.shardLo.toBytes(),
    shardHi: result.shardHi !== null ? result.shardHi.toBytes() : null,
  };
}

export function fromWireScanPageResult(result: WireScanPageResult): ShardScanPageResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: OrderedTerm.parse(result.splitKey),
        rightShardId: ShardId.parse(result.rightShardId),
      };
    }
    return result;
  }
  return {
    ok: true,
    entries: result.entries.map(fromWireKvEntry),
    nextCursor: result.nextCursor !== null ? Cursor.fromBytes(result.nextCursor) : null,
    nextShardId: result.nextShardId !== null ? ShardId.parse(result.nextShardId) : null,
    shardLo: OrderedTerm.parse(result.shardLo),
    shardHi: result.shardHi !== null ? OrderedTerm.parse(result.shardHi) : null,
  };
}

export function toWireCountRangeResult(result: ShardCountRangeResult): WireCountRangeResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: result.splitKey.toBytes(),
        rightShardId: result.rightShardId,
      };
    }
    return result;
  }
  return {
    ok: true,
    count: result.count,
    nextCursor: result.nextCursor !== null ? result.nextCursor.toBytes() : null,
    nextShardId: result.nextShardId,
    shardHi: result.shardHi !== null ? result.shardHi.toBytes() : null,
  };
}

export function fromWireCountRangeResult(result: WireCountRangeResult): ShardCountRangeResult {
  if (!result.ok) {
    if (result.code === "MOVED") {
      return {
        ok: false,
        code: "MOVED",
        splitKey: OrderedTerm.parse(result.splitKey),
        rightShardId: ShardId.parse(result.rightShardId),
      };
    }
    return result;
  }
  return {
    ok: true,
    count: result.count,
    nextCursor: result.nextCursor !== null ? Cursor.fromBytes(result.nextCursor) : null,
    nextShardId: result.nextShardId !== null ? ShardId.parse(result.nextShardId) : null,
    shardHi: result.shardHi !== null ? OrderedTerm.parse(result.shardHi) : null,
  };
}

export function toWireShardStatsReport(report: ShardStatsReport): WireShardStatsReport {
  return {
    shardId: report.shardId,
    lo: report.lo.toBytes(),
    hi: report.hi !== null ? report.hi.toBytes() : null,
    status: report.status,
    rowCount: report.rowCount,
    liveBytes: report.liveBytes,
    rps: report.rps,
    epoch: report.epoch,
    seq: report.seq,
    updatedAtMs: report.updatedAtMs,
  };
}

export function fromWireShardStatsReport(report: WireShardStatsReport): ShardStatsReport {
  return {
    shardId: ShardId.parse(report.shardId),
    lo: OrderedTerm.parse(report.lo),
    hi: report.hi !== null ? OrderedTerm.parse(report.hi) : null,
    status: report.status,
    rowCount: report.rowCount,
    liveBytes: report.liveBytes,
    rps: report.rps,
    epoch: StatsEpoch.parse(report.epoch),
    seq: StatsSeq.parse(report.seq),
    updatedAtMs: report.updatedAtMs,
  };
}

export function toWireRouterShardSummary(summary: RouterShardSummary): WireRouterShardSummary {
  return {
    shardId: summary.shardId,
    splitKey: summary.splitKey.toBytes(),
    hi: summary.hi !== null ? summary.hi.toBytes() : null,
    rightShardId: summary.rightShardId,
    status: summary.status,
    rowCount: summary.rowCount,
    liveBytes: summary.liveBytes,
    rps: summary.rps,
    epoch: summary.epoch,
    seq: summary.seq,
    updatedAtMs: summary.updatedAtMs,
  };
}

export function fromWireRouterShardSummary(summary: WireRouterShardSummary): RouterShardSummary {
  return {
    shardId: ShardId.parse(summary.shardId),
    splitKey: OrderedTerm.parse(summary.splitKey),
    hi: summary.hi !== null ? OrderedTerm.parse(summary.hi) : null,
    rightShardId: summary.rightShardId !== null ? ShardId.parse(summary.rightShardId) : null,
    status: summary.status,
    rowCount: summary.rowCount,
    liveBytes: summary.liveBytes,
    rps: summary.rps,
    epoch: StatsEpoch.parse(summary.epoch),
    seq: StatsSeq.parse(summary.seq),
    updatedAtMs: summary.updatedAtMs,
  };
}

export function toWireRouterTableStats(stats: RouterTableStats): WireRouterTableStats {
  return {
    rootId: stats.rootId,
    routeCount: stats.routeCount,
    totalRows: stats.totalRows,
    totalLiveBytes: stats.totalLiveBytes,
    totalRps: stats.totalRps,
    shards: stats.shards.map(toWireRouterShardSummary),
  };
}

export function fromWireRouterTableStats(stats: WireRouterTableStats): RouterTableStats {
  return {
    rootId: ShardId.parse(stats.rootId),
    routeCount: stats.routeCount,
    totalRows: stats.totalRows,
    totalLiveBytes: stats.totalLiveBytes,
    totalRps: stats.totalRps,
    shards: stats.shards.map(fromWireRouterShardSummary),
  };
}

export function toWireRouteEntry(entry: RouteEntry): WireRouteEntry {
  return { splitKey: entry.splitKey.toBytes(), shardId: entry.shardId };
}

export function fromWireRouteEntry(entry: WireRouteEntry): RouteEntry {
  return { splitKey: OrderedTerm.parse(entry.splitKey), shardId: ShardId.parse(entry.shardId) };
}

export function toWireSplitNotice(notice: SplitNotice): WireSplitNotice {
  return {
    splitKey: notice.splitKey.toBytes(),
    rightShardId: notice.rightShardId,
    ...(notice.leftStats !== undefined
      ? { leftStats: toWireShardStatsReport(notice.leftStats) }
      : {}),
    ...(notice.rightStats !== undefined
      ? { rightStats: toWireShardStatsReport(notice.rightStats) }
      : {}),
  };
}

export function fromWireSplitNotice(notice: WireSplitNotice): SplitNotice {
  return {
    splitKey: OrderedTerm.parse(notice.splitKey),
    rightShardId: ShardId.parse(notice.rightShardId),
    ...(notice.leftStats !== undefined
      ? { leftStats: fromWireShardStatsReport(notice.leftStats) }
      : {}),
    ...(notice.rightStats !== undefined
      ? { rightStats: fromWireShardStatsReport(notice.rightStats) }
      : {}),
  };
}
