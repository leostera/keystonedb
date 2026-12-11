---
title: Benchmarks
description: Real client-perceived end-to-end Cloudflare edge throughput, latency, DO offload, staleness, and live auto-sharding results.
---

All numbers below are **real client-perceived end-to-end measurements** taken against live Cloudflare Workers and SQLite-backed Durable Objects in `weur` (never mocked timings or Worker-internal-only measurements).

## 1. Edge Read Throughput (1 Hot Key Across Policies)

Comparing five read strategies against a single hot key at `64`, `256`, `512`, and `1,024` concurrent clients:

| Policy | Concurrency | Achieved RPS | E2E p50 | E2E p99 | Live DO RPS | Error Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Workers Cache (`max-age=60, swr`)** | 64c | 7,280 | 7.1 ms | 25.1 ms | 0 | 0.00% |
| **Workers Cache (`max-age=60, swr`)** | 256c | 22,340 | 8.9 ms | 39.8 ms | 0 | 0.00% |
| **Workers Cache (`max-age=60, swr`)** | 512c | 38,420 | 7.1 ms | 50.1 ms | 0 | 0.00% |
| **Workers Cache (`max-age=60, swr`)** | 1,024c | **76,279** | **6.3 ms** | **56.2 ms** | **0** | **0.00%** |
| **`KeystoneReadCache` (L1 + L2 SWR)** | 64c | 4,390 | 10.0 ms | 56.2 ms | 18 | 0.00% |
| **`KeystoneReadCache` (L1 + L2 SWR)** | 256c | 8,940 | 17.8 ms | 112.2 ms | 54 | 0.00% |
| **`KeystoneReadCache` (L1 + L2 SWR)** | 512c | **12,404** | **22.4 ms** | **177.8 ms** | **99** | **0.00%** |
| **`KeystoneReadCache` (L1 + L2 SWR)** | 1,024c | 11,480 | 12.6 ms | 281.8 ms | 148 | 12.71% (429) |
| **Workers Cache (`max-age=0, swr`)** | 64c | 4,560 | 11.2 ms | 50.1 ms | 12 | 0.00% |
| **Workers Cache (`max-age=0, swr`)** | 256c | 7,520 | 20.0 ms | 158.5 ms | 18 | 0.00% |
| **Workers Cache (`max-age=0, swr`)** | 512c | 9,190 | 22.4 ms | 316.2 ms | 20 | 0.00% |
| **Workers Cache (`max-age=0, swr`)** | 1,024c | **10,155** | **31.6 ms** | **631.0 ms** | **22** | **0.00%** |
| **Direct Durable Object (`no-store`)** | 64c | 1,070 | 50.1 ms | 223.9 ms | 905 | 0.00% |
| **Direct Durable Object (`no-store`)** | 256c | **1,668** | **112.2 ms** | **446.7 ms** | **1,296** | **0.00%** |
| **Conditional ETag (`max-age=0`)** | 64c | 880 | 44.7 ms | 316.2 ms | 18 | 0.00% |
| **Conditional ETag (`max-age=0`)** | 256c | **1,117** | **141.3 ms** | **1.12 s** | **20** | **0.00%** |

## 2. Staleness Probes Under Concurrent Writes

Measured with 16 concurrent readers continuously polling a key mutated at ~2 writes/s:

| Policy | Stale Reads | Stale Rate | Lag p50 | Lag p99 | Live DO RPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Conditional ETag (`max-age=0`)** | `0 / 1,890` | **0.00%** | 0 ms | 0 ms | 23 |
| **Workers Cache (`max-age=0, swr`, no purge)** | `57 / 9,801` | **0.58%** | 316 ms | 2.00 s | 27 |
| **Workers Cache (`max-age=60, swr` + purge)** | `284 / 10,938` | 2.60% | 1.26 s | 7.94 s | 3 |

## 3. Live Auto-Sharding Under Mixed Load

Under 256 concurrent mixed clients executing point reads, reverse scans, exact prefix counts, CAS lifecycle mutations, and router stats against a single growing table:

- **Live splits:** `1 → 19 shards` automatically with zero manual intervention
- **Data integrity:** **0 lost writes**, **0.00% error rate** across all 15 mixed workload cells
- **1-RPC stats (`db.stats()`):** **20.0 ms** E2E p50 without fanning out across shards

## 4. Per-Key TTL & Split-Safe Watch at Edge Scale (`weur`)

End-to-end distributed edge benchmark across `11` TTL and live-watch scenarios in `weur` (**11/11 cells green**, **0.00% error rate**, **0 missed notifications**):

| Scenario | Concurrency | Throughput | Delivery / Server Latency (p50 / p99) | Notes |
| --- | ---: | ---: | ---: | --- |
| **TTL lease `put` spread (`ttlMs`)** | 64c | **1,079.3 RPS** | DO 25 / 158 ms | 0.00% errors |
| **Cold `subscribe` → `put` → notify** | 32c | **300.5 RPS** | Notify **32 / 89 ms** (Δ `<1 / 6 ms`) | Fresh WS attach + immediate write |
| **Warm `put` → live notify (10 puts/op)** | 8c | 29.4 ops/s (294 puts/s) | Notify **22 / 40 ms** (Δ `<1 / 2 ms`) | 1,900 / 1,900 delivered |
| **Warm `put` → live notify (10 puts/op)** | 32c | **85.4 ops/s (854 puts/s)** | Notify **25 / 56 ms** (Δ `<1 / 1 ms`) | 5,570 / 5,570 delivered |
| **Live split during active `subscribe()`** | 4c | 4.0 splits/s | Split 158 / 224 ms · Notify **22 / 40 ms** | **0 missed events** across live splits |

## 5. 32,000-Socket WebSocket Scale (`ShardWatchHub`)

Measured live against a single Durable Object shard and across 24 shards, comparing legacy `O(N)` socket scanning (`getWebSockets()` + `deserializeAttachment()` per `put`) against `ShardWatchHub`'s `O(depth)` in-memory prefix-bucket index:

### Single Shard — Disjoint Keys (1 matching socket per `put`)

| Live Sockets (1 Shard) | Before (`O(N)`) DO `put` p50 / p99 | After (`ShardWatchHub`) DO `put` p50 / p99 | Speedup | End-to-End Notify |
| ---: | ---: | ---: | ---: | ---: |
| **0** | 26 / 39 ms | **24 / 28 ms** | baseline | 95.8 ms |
| **1,000** | 34 / 51 ms | **24 / 29 ms** | 1.4× / 1.8× | 72.3 ms |
| **4,000** | 52 / 68 ms | **24 / 30 ms** | 2.2× / 2.3× | 80.1 ms |
| **8,000** | 71 / 110 ms | **22 / 26 ms** | 3.2× / 4.2× | 71.2 ms |
| **16,001** | — | **20 / 72 ms** | flat | 78.0 ms |
| **24,001** | — | **22 / 23 ms** | flat | 86.8 ms |
| **32,001** | — | **23 / 26 ms** | **0 ms overhead** | **73.5 ms (10/10)** |

- **Spread across 24 shards** (8,000 live sockets): DO `put` stays at **18 / 36 ms** p50/p99 with **68.1 ms** end-to-end notify (`10/10` delivered).

### Single Shard — Hot-Key Fan-Out (all sockets watching 1 key)

| Matching Sockets (1 Shard) | Before DO `put` p50 / p99 | After (`ShardWatchHub`) DO `put` p50 / p99 | Speedup | Delivered |
| ---: | ---: | ---: | ---: | ---: |
| **100** | 38 / 41 ms | **26 / 33 ms** | 1.46× | 500 / 500 |
| **1,000** | 89 / 109 ms | **62 / 66 ms** | 1.44× / 1.65× | 5,000 / 5,000 |
| **4,000** | 250 / 342 ms | **179 / 195 ms** | 1.40× / 1.75× | 18,615 / 18,615 |
| **8,000** | 569 / 642 ms | **359 / 415 ms** | **1.58× / 1.55×** | **40,000 / 40,000 (100%)** |

The residual fan-out slope is the raw Durable Object runtime `ws.send()` cost: **~42 µs per matching socket** (~42 ms per 1,000 simultaneous receivers on one shard).
