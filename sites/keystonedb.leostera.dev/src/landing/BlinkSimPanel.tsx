import { useState } from "react";
import {
  createInitialBlinkSim,
  formatRange,
  insertHotBatch,
  simulateStaleRead,
  triggerBlinkSplit,
} from "./blink-sim";

export function BlinkSimPanel() {
  const [sim, setSim] = useState(() => triggerBlinkSplit(insertHotBatch(createInitialBlinkSim())));
  const isolateIsStale = sim.isolateCache.length < sim.router.length;

  return (
    <div className="blink-stage">
      <div className="blink-toolbar">
        <div className="sim-actions" role="group" aria-label="B-link simulator controls">
          <button
            type="button"
            className="sim-btn sim-btn-primary"
            onClick={() => setSim((s) => triggerBlinkSplit(s))}
          >
            Split hottest shard
          </button>
          <button
            type="button"
            className="sim-btn"
            onClick={() => setSim((s) => insertHotBatch(s))}
          >
            Insert 3 keys
          </button>
          <button
            type="button"
            className="sim-btn"
            onClick={() => setSim((s) => simulateStaleRead(s))}
          >
            {isolateIsStale ? "Send stale isolate read" : "Send warm read"}
          </button>
          <button
            type="button"
            className="sim-btn sim-btn-ghost"
            onClick={() => setSim(createInitialBlinkSim())}
          >
            Reset
          </button>
        </div>

        <div className="blink-telemetry">
          <span>
            <strong>{sim.shards.length}</strong> {sim.shards.length === 1 ? "shard" : "shards"}
          </span>
          <span aria-hidden="true">·</span>
          <span>
            <strong>{sim.totalWrites}</strong> writes
          </span>
          <span aria-hidden="true">·</span>
          <span>
            <strong>{sim.lostWrites}</strong> lost
          </span>
          <span className={isolateIsStale ? "status-pill status-stale" : "status-pill status-sync"}>
            {isolateIsStale ? "Isolate cache stale" : "Isolate cache synced"}
          </span>
        </div>
      </div>

      <div className="shard-chain" aria-label="Live Durable Object shard chain">
        {sim.shards.map((shard) => (
          <div className="shard-slot" key={shard.id}>
            <div className={shard.splitFlash ? "shard-node shard-node-active" : "shard-node"}>
              <div className="shard-node-head">
                <code>{shard.id}</code>
                <span className="shard-count">{shard.keys.length} keys</span>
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
              <span className="blink-arrow" aria-hidden="true" title="Right-sibling B-link">
                →
              </span>
            )}
          </div>
        ))}
      </div>

      <div className="blink-routing-compare">
        <div className="route-table">
          <div className="route-label">Monotonic router DO</div>
          <div className="route-entries">
            {sim.router.map((r) => (
              <code key={`${r.splitKey}-${r.shardId}`}>
                {r.splitKey === "" ? "−∞" : `"${r.splitKey}"`} → {r.shardId}
              </code>
            ))}
          </div>
        </div>
        <div className="route-table">
          <div className="route-label">
            Worker isolate LRU cache {isolateIsStale ? "(behind — self-heals on MOVED)" : "(current)"}
          </div>
          <div className="route-entries">
            {sim.isolateCache.map((r) => (
              <code key={`${r.splitKey}-${r.shardId}`}>
                {r.splitKey === "" ? "−∞" : `"${r.splitKey}"`} → {r.shardId}
              </code>
            ))}
          </div>
        </div>
      </div>

      <div className={`sim-log sim-log-${sim.lastEvent.kind}`} role="status">
        {sim.lastEvent.text}
      </div>
    </div>
  );
}
