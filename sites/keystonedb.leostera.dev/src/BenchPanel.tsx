import {
  CONCURRENCY_LEVELS,
  formatMs,
  formatRps,
  READ_POLICIES,
  type ConcurrencyLevel,
} from "./benchmarks";

export function BenchPanel({
  concurrency,
  onSelectConcurrency,
}: {
  concurrency: ConcurrencyLevel;
  onSelectConcurrency: (c: ConcurrencyLevel) => void;
}) {
  const activeRows = READ_POLICIES.flatMap((policy) => {
    const point = policy.points[concurrency];
    return point ? [{ policy, point }] : [];
  });
  const maxRps = Math.max(...activeRows.map((r) => r.point.rps), 1);

  return (
    <div className="bench-table-wrap">
      <div className="bench-bar-head">
        <span className="bench-meta-note">
          Client-perceived E2E latency · 1 hot key · Cloudflare <code>weur</code>
        </span>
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
      </div>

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
    </div>
  );
}
