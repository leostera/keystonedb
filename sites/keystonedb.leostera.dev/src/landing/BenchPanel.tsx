import { useState } from "react";
import {
  CONCURRENCY_LEVELS,
  formatMs,
  formatRps,
  READ_POLICIES,
  WATCH_SCALE_POINTS,
  type ConcurrencyLevel,
} from "./benchmarks";

export function BenchPanel({
  concurrency,
  onSelectConcurrency,
}: {
  concurrency: ConcurrencyLevel;
  onSelectConcurrency: (c: ConcurrencyLevel) => void;
}) {
  const [view, setView] = useState<"reads" | "watch">("reads");
  const activeRows = READ_POLICIES.flatMap((policy) => {
    const point = policy.points[concurrency];
    return point ? [{ policy, point }] : [];
  });
  const maxRps = Math.max(...activeRows.map((r) => r.point.rps), 1);
  const maxWatchMs = 80;

  return (
    <div className="bench-table-wrap">
      <div className="bench-bar-head">
        <div className="pill-switch" role="tablist" aria-label="Benchmark category">
          <button
            type="button"
            role="tab"
            aria-selected={view === "reads"}
            aria-pressed={view === "reads"}
            onClick={() => setView("reads")}
          >
            Edge Reads (76k RPS)
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={view === "watch"}
            aria-pressed={view === "watch"}
            onClick={() => setView("watch")}
          >
            Live Watch (32k sockets/shard)
          </button>
        </div>

        {view === "reads" ? (
          <div className="pill-switch" role="group" aria-label="Concurrent clients">
            {CONCURRENCY_LEVELS.map((c) => (
              <button
                key={c}
                type="button"
                aria-pressed={concurrency === c}
                onClick={() => onSelectConcurrency(c)}
              >
                {c} clients
              </button>
            ))}
          </div>
        ) : (
          <span className="bench-meta-note">
            1 Durable Object shard · disjoint keys · <code>ShardWatchHub</code> O(depth) vs legacy O(N)
          </span>
        )}
      </div>

      {view === "reads" ? (
        <div className="bench-list">
          {activeRows.map(({ policy, point }, idx) => {
            const widthPct = Math.max(2.5, (point.rps / maxRps) * 100);
            const isLeader = idx === 0;
            return (
              <div className="bench-row" key={policy.id}>
                <div className="bench-row-info">
                  <div className="bench-row-name">{policy.label}</div>
                  <div className="bench-row-desc">{policy.summary}</div>
                </div>
                <div className="bench-row-bar">
                  <div className="bar-track">
                    <div
                      className={isLeader ? "bar-fill bar-fill-primary" : "bar-fill bar-fill-stone"}
                      style={{ width: `${widthPct}%` }}
                    />
                  </div>
                  <div className="bench-numbers">
                    <span className="num-rps">{formatRps(point.rps)} rps</span>
                    <span>p50 {formatMs(point.p50Ms)}</span>
                    <span>p99 {formatMs(point.p99Ms)}</span>
                    <span>DO {formatRps(point.doRps)} rps</span>
                    {policy.stalePct !== null && (
                      <span>
                        {policy.stalePct === 0 ? "0.00% stale" : `${policy.stalePct}% stale`}
                      </span>
                    )}
                    {point.errPct > 0 && <span className="num-warn">{point.errPct}% 429</span>}
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      ) : (
        <div className="bench-list">
          {WATCH_SCALE_POINTS.map((pt) => {
            const afterWidth = Math.max(4, Math.min(100, (pt.afterP50Ms / maxWatchMs) * 100));
            const beforeWidth =
              pt.beforeP50Ms !== null
                ? Math.max(4, Math.min(100, (pt.beforeP50Ms / maxWatchMs) * 100))
                : null;
            return (
              <div className="bench-row" key={pt.sockets}>
                <div className="bench-row-info">
                  <div className="bench-row-name">{pt.label}</div>
                  <div className="bench-row-desc">
                    {pt.beforeP50Ms !== null
                      ? `Before O(N): ${pt.beforeP50Ms} ms p50`
                      : "0 failed · 100% delivered"}
                  </div>
                </div>
                <div className="bench-row-bar">
                  <div className="bar-track">
                    {beforeWidth !== null && (
                      <div
                        className="bar-fill bar-fill-stone"
                        style={{ width: `${beforeWidth}%`, opacity: 0.35, position: "absolute" }}
                      />
                    )}
                    <div
                      className="bar-fill bar-fill-primary"
                      style={{ width: `${afterWidth}%`, position: "relative" }}
                    />
                  </div>
                  <div className="bench-numbers">
                    <span className="num-rps">DO put {pt.afterP50Ms} ms p50</span>
                    <span>p99 {pt.afterP99Ms} ms</span>
                    <span>E2E notify {formatMs(pt.notifyMs)}</span>
                    {pt.beforeP50Ms !== null && pt.beforeP50Ms > pt.afterP50Ms + 5 && (
                      <span>{(pt.beforeP50Ms / pt.afterP50Ms).toFixed(1)}× faster</span>
                    )}
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
