import { useState } from "react";
import {
  createInitialBlinkSim,
  formatRange,
  insertHotBatch,
  simulateStaleRead,
  triggerBlinkSplit,
} from "./blink-sim";

export function BlinkSimPanel() {
  const [sim, setSim] = useState(createInitialBlinkSim);
  const isolateIsStale = sim.isolateCache.length < sim.router.length;

  return (
    <figure className="panel-card">
      <figcaption className="panel-head">
        <div>
          <h2>Lehman-Yao B-link auto-sharding</h2>
          <p className="panel-sub">
            {sim.shards.length} {sim.shards.length === 1 ? "shard" : "shards"} · {sim.totalWrites}{" "}
            writes · {sim.lostWrites} lost
          </p>
        </div>
        <span className={isolateIsStale ? "badge-warn" : "badge-accent"}>
          {isolateIsStale ? "Isolate cache stale" : "Isolate cache synced"}
        </span>
      </figcaption>

      <div className="sim-actions" role="group" aria-label="B-link simulator controls">
        <button
          type="button"
          className="sim-btn"
          onClick={() => setSim((s) => insertHotBatch(s))}
        >
          +3 writes
        </button>
        <button
          type="button"
          className="sim-btn sim-btn-primary"
          onClick={() => setSim((s) => triggerBlinkSplit(s))}
        >
          Trigger B-link split
        </button>
        <button
          type="button"
          className="sim-btn"
          onClick={() => setSim((s) => simulateStaleRead(s))}
        >
          {isolateIsStale ? "Stale read (MOVED)" : "Warm read"}
        </button>
        <button
          type="button"
          className="sim-btn sim-btn-ghost"
          onClick={() => setSim(createInitialBlinkSim())}
        >
          Reset
        </button>
      </div>

      <div className="shard-chain" aria-label="Live shard chain">
        {sim.shards.map((shard) => (
          <div className="shard-slot" key={shard.id}>
            <div className={shard.splitFlash ? "shard-box shard-box-flash" : "shard-box"}>
              <div className="shard-box-head">
                <code>{shard.id}</code>
                <span className="shard-count">{shard.keys.length}k</span>
              </div>
              <div className="shard-range">{formatRange(shard.lo, shard.hi)}</div>
              <div className="shard-keys">
                {shard.keys.slice(0, 4).map((k) => (
                  <span className="key-chip" key={k}>
                    {k}
                  </span>
                ))}
                {shard.keys.length > 4 && (
                  <span className="key-chip key-chip-more">+{shard.keys.length - 4}</span>
                )}
              </div>
            </div>
            {shard.rightLink !== null && (
              <span className="blink-arrow" aria-hidden="true" title="Right-sibling B-link pointer">
                →
              </span>
            )}
          </div>
        ))}
      </div>

      <div className={`sim-log sim-log-${sim.lastEvent.kind}`} role="status">
        {sim.lastEvent.text}
      </div>

      <p className="panel-footnote">
        When a shard gets big or hot, KeystoneDB copies the upper half into a new Durable Object,
        atomically narrows the left bound, and leaves a right-sibling link so stale callers chase{" "}
        <code>MOVED</code> without blocking reads.
      </p>
    </figure>
  );
}
