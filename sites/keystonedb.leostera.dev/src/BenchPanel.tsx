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
    <figure className="panel-card">
      <figcaption className="panel-head">
        <div>
          <h2>Edge read throughput</h2>
          <p className="panel-sub">Client-perceived E2E latency · 1 hot key · Cloudflare weur</p>
        </div>
        <div className="pill-switch" role="group" aria-label="Concurrent clients">
          {CONCURRENCY_LEVELS.map((c) => (
            <button
              key={c}
              type="button"
              aria-pressed={concurrency === c}
              onClick={() => onSelectConcurrency(c)}
            >
              {c}c
            </button>
          ))}
        </div>
      </figcaption>

      <div className="bench-rows">
        {activeRows.map(({ policy, point }, idx) => {
          const widthPct = Math.max(3, (point.rps / maxRps) * 100);
          const isLeader = idx === 0;
          return (
            <div className="policy-block" key={policy.id}>
              <div className="policy-heading">
                <span className="policy-name">{policy.label}</span>
                <span className={isLeader ? "badge-accent" : "badge-muted"}>{policy.badge}</span>
              </div>
              <div className="bar-line">
                <div className="bar-track">
                  <div
                    className={isLeader ? "bar-fill bar-fill-primary" : "bar-fill bar-fill-stone"}
                    style={{ width: `${widthPct}%` }}
                  />
                </div>
                <span className="bar-rps">{formatRps(point.rps)} rps</span>
              </div>
              <div className="policy-meta">
                <span>p50 {formatMs(point.p50Ms)}</span>
                <span>p99 {formatMs(point.p99Ms)}</span>
                <span>DO {formatRps(point.doRps)} rps</span>
                {policy.stalePct !== null && (
                  <span>{policy.stalePct === 0 ? "0.00% stale" : `${policy.stalePct}% stale`}</span>
                )}
                {point.errPct > 0 && <span className="meta-warn">{point.errPct}% 429</span>}
              </div>
            </div>
          );
        })}
      </div>

      <p className="panel-footnote">
        Measured end-to-end against live Durable Objects in Cloudflare <code>weur</code>. Use{" "}
        <code>no-store</code> for linearizable CAS/fences, <code>max-age=0, swr</code> for mutable
        hot reads (99.8% DO offload), and <code>max-age=60, swr</code> for immutable hot records.
      </p>
    </figure>
  );
}
