import { useState } from "react";
import {
  CONCURRENCY_LEVELS,
  formatMs,
  formatRps,
  READ_POLICIES,
  type ConcurrencyLevel,
} from "./benchmarks";

export function BenchPanel() {
  const [concurrency, setConcurrency] = useState<ConcurrencyLevel>(
    CONCURRENCY_LEVELS[CONCURRENCY_LEVELS.length - 1]!,
  );

  const activeRows = READ_POLICIES.flatMap((policy) => {
    const point = policy.points[concurrency];
    return point ? [{ policy, point }] : [];
  });
  const maxRps = Math.max(...activeRows.map((r) => r.point.rps), 1);

  return (
    <div className="bench-panel">
      <div className="bench-tabs" role="group" aria-label="Concurrent clients">
        {CONCURRENCY_LEVELS.map((c) => (
          <button
            key={c}
            type="button"
            className={`bench-tab ${concurrency === c ? "is-active" : ""}`}
            aria-pressed={concurrency === c}
            onClick={() => setConcurrency(c)}
          >
            {c} concurrent clients
          </button>
        ))}
      </div>

      <div className="bench-body">
        <p className="bench-summary">
          Client-perceived end-to-end latency against a single hot key on Cloudflare{" "}
          <code>weur</code>. Compare strict linearizable Durable Object reads with tunable edge
          caching policies.
        </p>

        <div className="bench-bars">
          {activeRows.map(({ policy, point }, idx) => {
            const widthPct = Math.max(2.5, (point.rps / maxRps) * 100);
            return (
              <div className="bench-bar-row" key={policy.id}>
                <div className="bench-bar-label">
                  {policy.label}
                  <span className="bench-bar-sub">{policy.summary}</span>
                </div>
                <div className="bench-track">
                  <div
                    className={`bench-fill ${idx === 0 ? "is-accent" : ""}`}
                    style={{ width: `${widthPct}%` }}
                  />
                </div>
                <div className="bench-bar-val">
                  {formatRps(point.rps)} RPS · p50 {formatMs(point.p50Ms)}
                </div>
              </div>
            );
          })}
        </div>

        <div className="bench-meta-row">
          <span>Write split storm: 1 → 19 shards live · 1,452 RPS · 0% errors</span>
          <span>Hot key SWR: 99.8% DO offload · 0.58% stale (4.5× fresher than max-age=60)</span>
        </div>
      </div>
    </div>
  );
}
