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
