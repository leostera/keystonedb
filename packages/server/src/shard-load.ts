// In-memory sliding-window RPS and hot-key tracker for a KEYSTONE shard DO.
// Zero SQLite writes on the hot path; resets cleanly on DO eviction.

import type { OrderedTerm } from "@keystonedb/shared";

const DEFAULT_WINDOW_SECONDS = 5;
const DEFAULT_HOT_KEY_SAMPLE_SIZE = 64;
const MS_PER_SECOND = 1_000;

interface SecondBucket {
  second: number;
  count: number;
}

export class ShardLoadTracker {
  private readonly windowSeconds: number;
  private readonly buckets: SecondBucket[];
  private readonly hotKeySampleSize: number;
  private readonly hotKeys: Array<OrderedTerm | undefined>;
  private hotKeyCursor = 0;
  private firstObservedSecond: number | null = null;

  constructor(
    windowSeconds = DEFAULT_WINDOW_SECONDS,
    hotKeySampleSize = DEFAULT_HOT_KEY_SAMPLE_SIZE,
  ) {
    this.windowSeconds = Math.max(1, Math.floor(windowSeconds));
    this.buckets = Array.from({ length: this.windowSeconds }, () => ({ second: -1, count: 0 }));
    this.hotKeySampleSize = Math.max(2, Math.floor(hotKeySampleSize));
    this.hotKeys = Array.from({ length: this.hotKeySampleSize }, () => undefined);
  }

  // Record one or more requests (accepted or refused) into the current 1-second bucket.
  record(nowMs: number, key?: OrderedTerm, count = 1): void {
    const second = Math.floor(nowMs / MS_PER_SECOND);
    if (this.firstObservedSecond === null || second < this.firstObservedSecond) {
      this.firstObservedSecond = second;
    }
    const slot = ((second % this.windowSeconds) + this.windowSeconds) % this.windowSeconds;
    const bucket = this.buckets[slot];
    if (bucket !== undefined) {
      if (bucket.second === second) {
        bucket.count += count;
      } else {
        bucket.second = second;
        bucket.count = count;
      }
    }
    if (key !== undefined) {
      this.hotKeys[this.hotKeyCursor] = key;
      this.hotKeyCursor = (this.hotKeyCursor + 1) % this.hotKeySampleSize;
    }
  }

  // Sliding request rate (req/s) over up to `windowSeconds` seconds.
  // Clamps denominator to >= 1s so tiny bursts never look infinite, while a true
  // flood (>maxRps in <= 1s) triggers immediately without waiting a full 5 seconds.
  rps(nowMs: number): number {
    const second = Math.floor(nowMs / MS_PER_SECOND);
    const oldest = second - this.windowSeconds + 1;
    let total = 0;
    for (const bucket of this.buckets) {
      if (bucket.second >= oldest && bucket.second <= second) {
        total += bucket.count;
      }
    }
    if (total === 0 || this.firstObservedSecond === null) {
      return 0;
    }
    const elapsedSeconds = Math.min(
      this.windowSeconds,
      Math.max(1, second - this.firstObservedSecond + 1),
    );
    return total / elapsedSeconds;
  }

  // Pick a split point strictly inside (lo, hi) that divides recent hot traffic in half.
  // When `colocationDepth` is set, projects each sampled key onto its depth-`d` group prefix
  // so hot-key splits never cut inside an entity group.
  // Returns null if all sampled keys (or groups) are identical or none fall in (lo, hi).
  pickHotKeySplitPoint(
    lo: OrderedTerm,
    hi: OrderedTerm | null,
    colocationDepth: number | null = null,
  ): OrderedTerm | null {
    const inRange: OrderedTerm[] = [];
    for (const key of this.hotKeys) {
      if (key === undefined) continue;
      const projected = colocationDepth !== null ? key.prefixOfDepth(colocationDepth) : key;
      if (projected === null) continue;
      if (projected.lt(lo)) continue;
      if (hi !== null && projected.gte(hi)) continue;
      inRange.push(projected);
    }
    if (inRange.length < 2) return null;

    inRange.sort((a, b) => a.compare(b));
    const first = inRange[0];
    const last = inRange.at(-1);
    if (first === undefined || last === undefined || first.equals(last)) {
      return null;
    }

    const median = inRange[Math.floor(inRange.length / 2)];
    if (median !== undefined && median.gt(lo) && !median.equals(first)) {
      return median;
    }

    // If the smallest key makes up >= 50% of samples, split at the first strictly
    // larger key so the hot key isolates cleanly onto the left shard.
    for (const candidate of inRange) {
      if (candidate.gt(first) && candidate.gt(lo)) {
        return candidate;
      }
    }
    return null;
  }

  resetHotKeys(): void {
    this.hotKeys.fill(undefined);
    this.hotKeyCursor = 0;
  }
}
