---
title: Errors & Backpressure
description: Complete KeystoneDB error hierarchy, overload reason codes, and recommended client retry handling.
---

All KeystoneDB errors extend `KeystoneError` (`@keystonedb/shared`) and carry a machine-readable `code` (`KeystoneErrorCode`) plus the originating `operation` (`KeystoneOperation`).

## Error Hierarchy

| Class | `code` | When It Is Thrown | Recovery / Guidance |
| --- | --- | --- | --- |
| `KeystoneOverloadedError` | `"OVERLOADED"` | Shard rejected a request after `KeystoneClient` exhausted retries (`SPLIT_IN_PROGRESS`, `SHARD_SIZE_LIMIT`, `OUTBOX_BACKPRESSURE`, or runtime DO overload). | Shed load / return HTTP `429` or `503` with `Retry-After`; inspect `err.reason` (`OverloadReason`). |
| `KeystoneMaxHopsExceededError` | `"MAX_HOPS_EXCEEDED"` | A point op or scan exceeded `maxHops` consecutive `MOVED` redirects (e.g., routing loop or extreme split churn). | Safe to retry the request from the top level; verify router health if persistent. |
| `KeystoneRetriesExceededError` | `"RETRIES_EXCEEDED"` | Client exhausted transient RPC retry budget. | Retry with outer backoff or surface `503`. |
| `KeystoneKeyOutOfRangeError` | `"KEY_OUT_OF_RANGE"` | Direct shard call received a key `< shard.lo` (misrouted request). | Route through `KeystoneClient` rather than calling shard internals directly. |
| `KeystoneInvalidScanLimitError` | `"INVALID_SCAN_LIMIT"` | `scan()` or `scanPage()` received a non-positive, fractional, `NaN`, or `Infinity` limit. | Pass a positive safe integer `limit`. |
| `KeystoneInvalidSplitPointError` | `"INVALID_SPLIT_POINT"` | `beginSplit()` received `mid <= lo` or `mid >= hi`. | Use `pickByteMedianSplitKey()` or `pickHotKeySplitPoint()`. |
| `KeystoneUninitializedShardError` | `"UNINITIALIZED_SHARD"` | Operation hit a non-root shard before `applySplitCopy()` initialized it. | Retry via `KeystoneClient` (non-root shards intentionally never auto-call `initRoot()`). |

## Overload Reasons (`OverloadReason`)

When `err instanceof KeystoneOverloadedError`, `err.reason` distinguishes the exact backpressure cause:

- `"SPLIT_IN_PROGRESS"` — Target key range `[mid, hi)` is briefly write-frozen during a live B-link split cutover.
- `"SHARD_SIZE_LIMIT"` — Shard `kvBytes` hit `maxBytes` (default 1 GiB) while waiting for a split to complete.
- `"OUTBOX_BACKPRESSURE"` — Pending `keystone_outbox` rows hit `maxOutboxRows` (default 10,000); protects primary shards from unbounded growth when secondary index writes fail.
- `"RUNTIME_OVERLOADED"` — Underlying Cloudflare Durable Object runtime reported overload / rate limiting.

## Handling Errors in a Worker

```ts
import { KeystoneOverloadedError } from "keystonedb/shared";

try {
  using db = env.KEYSTONE.open(tenantId);
  await db.put(["item", id], payload);
} catch (err) {
  if (err instanceof KeystoneOverloadedError) {
    return new Response(err.message, {
      status: 429,
      headers: { "Retry-After": "1" },
    });
  }
  throw err;
}
```
