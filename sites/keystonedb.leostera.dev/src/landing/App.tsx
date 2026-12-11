import { useEffect, useState } from "react";
import {
  ENGINE_PILLARS,
  INSTALL_COMMAND,
  ONBOARD_PROMPT,
  USE_CASES,
  type ConcurrencyLevel,
  type SnippetId,
} from "./benchmarks";
import { BenchPanel } from "./BenchPanel";
import { BlinkSimPanel } from "./BlinkSimPanel";
import { copyText } from "./clipboard";
import { CodePanel } from "./CodePanel";
import { KeystoneMark } from "./KeystoneMark";

export const installCommand = INSTALL_COMMAND;
export const onboardPrompt = ONBOARD_PROMPT;

function AgentMarks() {
  return (
    <svg
      className="agent-marks"
      width="132"
      height="32"
      viewBox="0 0 132 32"
      fill="none"
      aria-hidden="true"
    >
      <g stroke="#c24d25" strokeWidth="2.2" strokeLinecap="round">
        {Array.from({ length: 12 }, (_, i) => (
          <path key={i} d="M15 3v7" transform={`rotate(${i * 30} 15 16)`} />
        ))}
      </g>
      <path
        d="M49 3c3-2 6 0 7 3 4-1 7 2 7 6 3 2 3 6 0 8 0 5-4 8-8 7-3 3-7 2-9-1-5 1-8-3-7-7-3-3-2-7 1-9-1-4 3-7 6-6l3-1Z"
        fill="#181512"
      />
      <path
        d="m46 12 3 4-3 4m7 0h5"
        stroke="white"
        strokeWidth="1.8"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <path d="m82 2 14 8v15l-14 7-14-8V10l14-8Z" fill="#181512" />
      <path d="m69 10 13 7 13-7M82 17v14" stroke="white" strokeWidth="1.8" />
      <path d="M105 3h24v27h-24z" fill="#181512" />
      <path d="M111 9h12v15h-12z" fill="white" />
      <path d="M111 9h12v5h-12z" fill="#b5b2ab" />
    </svg>
  );
}

function PillarIcon({ id }: { id: string }) {
  switch (id) {
    case "instant":
      return (
        <svg width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <rect x="2.5" y="3.5" width="6" height="6" rx="1.5" stroke="currentColor" strokeWidth="1.6" />
          <rect x="11.5" y="3.5" width="6" height="6" rx="1.5" stroke="currentColor" strokeWidth="1.6" />
          <rect x="2.5" y="12.5" width="6" height="4.5" rx="1.5" stroke="currentColor" strokeWidth="1.6" />
          <path d="M14.5 12v5M12 14.5h5" stroke="#c24d25" strokeWidth="1.8" strokeLinecap="round" />
        </svg>
      );
    case "sharding":
      return (
        <svg width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <rect x="2" y="6" width="5.5" height="8" rx="1.5" stroke="currentColor" strokeWidth="1.6" />
          <rect x="12.5" y="6" width="5.5" height="8" rx="1.5" stroke="#c24d25" strokeWidth="1.6" />
          <path d="M8.5 10h3m-1.2-2 1.8 2-1.8 2" stroke="#c24d25" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      );
    case "idle":
      return (
        <svg width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <path d="M15.8 12.2A6.5 6.5 0 0 1 7.8 4.2a6.5 6.5 0 1 0 8 8Z" stroke="currentColor" strokeWidth="1.6" strokeLinejoin="round" />
        </svg>
      );
    case "primitives":
      return (
        <svg width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <path d="M3.5 5.5h13M3.5 10h9M3.5 14.5h11" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" />
          <circle cx="15.5" cy="10" r="2" fill="#c24d25" />
        </svg>
      );
    default:
      return (
        <svg width="20" height="20" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <circle cx="10" cy="10" r="7" stroke="currentColor" strokeWidth="1.6" />
          <path d="M3.5 10h13M10 3c2 2 3 4.4 3 7s-1 5-3 7c-2-2-3-4.4-3-7s1-5 3-7Z" stroke="currentColor" strokeWidth="1.4" />
        </svg>
      );
  }
}

export default function App() {
  const [concurrency, setConcurrency] = useState<ConcurrencyLevel>(256);
  const [snippetId, setSnippetId] = useState<SnippetId>("rpc");
  const [copy, setCopy] = useState<"ready" | "prompt" | "install" | "snippet" | "failed">("ready");

  useEffect(() => {
    if (copy === "ready") return;
    const timeout = setTimeout(() => setCopy("ready"), 2800);
    return () => clearTimeout(timeout);
  }, [copy]);

  async function copyAndSay(text: string, copied: "prompt" | "install" | "snippet") {
    try {
      await copyText(text);
      setCopy(copied);
    } catch {
      setCopy("failed");
    }
  }

  return (
    <div className="site">
      <header className="topbar">
        <div className="container topbar-inner">
          <a className="topbar-brand" href="#top">
            <img src="/keystonedb.svg" width="28" height="28" alt="" aria-hidden="true" />
            <span>KeystoneDB</span>
          </a>
          <nav className="topbar-nav" aria-label="Primary">
            <a href="/docs/get-started/introduction/">Docs</a>
            <a href="#architecture">The engine</a>
            <a href="#live-split">Live split</a>
            <a href="#benchmarks">Benchmarks</a>
            <a href="/docs/get-started/quickstart/">Quickstart</a>
          </nav>
          <div className="topbar-links">
            <a href="/llms.txt">/llms.txt</a>
            <a href="https://www.npmjs.com/package/keystonedb">npm</a>
            <a
              className="icon-link"
              href="https://github.com/leostera/keystonedb"
              aria-label="KeystoneDB on GitHub"
            >
              <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
                <path d="M12 .297c-6.63 0-12 5.373-12 12 0 5.303 3.438 9.8 8.205 11.385.6.113.82-.258.82-.577 0-.285-.01-1.04-.015-2.04-3.338.724-4.042-1.61-4.042-1.61C4.422 18.07 3.633 17.7 3.633 17.7c-1.087-.744.084-.729.084-.729 1.205.084 1.838 1.236 1.838 1.236 1.07 1.835 2.809 1.305 3.495.998.108-.776.417-1.305.76-1.605-2.665-.3-5.466-1.332-5.466-5.93 0-1.31.465-2.38 1.235-3.22-.135-.303-.54-1.523.105-3.176 0 0 1.005-.322 3.3 1.23.96-.267 1.98-.399 3-.405 1.02.006 2.04.138 3 .405 2.28-1.552 3.285-1.23 3.285-1.23.645 1.653.24 2.873.12 3.176.765.84 1.23 1.91 1.23 3.22 0 4.61-2.805 5.625-5.475 5.92.42.36.81 1.096.81 2.22 0 1.606-.015 2.896-.015 3.286 0 .315.21.69.825.57C20.565 22.092 24 17.592 24 12.297c0-6.627-5.373-12-12-12" />
              </svg>
            </a>
          </div>
        </div>
      </header>

      <main id="top">
        {/* 1. Asymmetric Hero */}
        <section className="band-light hero-band" aria-labelledby="hero-title">
          <div className="container hero-grid">
            <div className="hero-copy">
              <div className="hero-mark-row">
                <div className="keystone-mark">
                  <KeystoneMark />
                </div>
              </div>
              <h1 id="hero-title">
                Millions of databases.
                <br />
                Built on Durable Objects.
              </h1>
              <p className="hero-lead">
                Strongly consistent storage, TTL leases, and live WebSocket subscriptions on
                Cloudflare Durable Objects. Spins up on first call, hibernates at $0 idle compute,
                and splits live without dropping a write or a watcher.
              </p>

              <div className="hero-actions">
                <a className="docs-cta" href="/docs/get-started/introduction/">
                  Read the docs
                </a>
                <button
                  type="button"
                  className="install-pill"
                  onClick={() => copyAndSay(installCommand, "install")}
                >
                  <span className="install-prompt" aria-hidden="true">
                    $
                  </span>
                  <code>{installCommand}</code>
                </button>
                <button
                  type="button"
                  className="onboard-btn"
                  onClick={() => copyAndSay(onboardPrompt, "prompt")}
                >
                  <span>Onboard your agent</span>
                  <AgentMarks />
                </button>
              </div>

              <p className={copy === "ready" ? "sr-only" : "toast-inline"} role="status">
                {copy === "prompt"
                  ? "Agent setup prompt copied — paste it into Claude, Codex, OpenCode, or Pi."
                  : copy === "install"
                    ? "Copied: bunx keystonedb create my-db"
                    : copy === "snippet"
                      ? "Code snippet copied."
                      : copy === "failed"
                        ? "Couldn’t copy to clipboard."
                        : ""}
              </p>
            </div>

            <div className="hero-code-panel">
              <div className="code-slab">
                <div className="code-slab-head">
                  <code>worker.ts</code>
                  <span className="code-slab-meta">Workers RPC · zero connection pools</span>
                </div>
                <pre className="code-slab-body">
                  <code>
                    <span className="tok-cm">
                      {"// Instant DB · $0 idle · TTL leases · live push\n"}
                    </span>
                    <span className="tok-kw">using</span> db = env.KEYSTONE.
                    <span className="tok-fn">open</span>(<span className="tok-str">"acme-corp"</span>
                    , {"{ jurisdiction: "}
                    <span className="tok-str">"eu"</span>
                    {" });\n\n"}
                    <span className="tok-kw">await</span> db.<span className="tok-fn">put</span>(
                    {"\n  ["}
                    <span className="tok-str">"lease"</span>, <span className="tok-str">"leader"</span>
                    {"],\n  { node: "}
                    <span className="tok-str">"eu-1"</span>
                    {" },\n  { ifAbsent: "}
                    <span className="tok-kw">true</span>
                    {", ttlMs: 30_000 },\n);\n\n"}
                    <span className="tok-kw">await using</span> events ={" "}
                    <span className="tok-kw">await</span> db.<span className="tok-fn">subscribe</span>(
                    {"["}
                    <span className="tok-str">"config"</span>
                    {"]);\n"}
                    <span className="tok-kw">for await</span> (<span className="tok-kw">const</span>{" "}
                    ev <span className="tok-kw">of</span> events) {"{ ... }"}
                  </code>
                </pre>
                <div className="code-slab-foot">
                  <span>Auto-disposes via using</span>
                  <span>CAS · TTL alarms · 32k WS / shard</span>
                </div>
              </div>
            </div>
          </div>
        </section>

        {/* 2. Architectural Shift (Turso-inspired mental model comparison) */}
        <section className="band-paper shift-band" aria-labelledby="shift-title">
          <div className="container">
            <h2 id="shift-title" className="section-title">
              The database wasn’t built for a world where every user, repo, and agent wants its own.
            </h2>
            <p className="section-lead">
              Shared clusters force every tenant through one pooler, one bill, and one manual
              sharding cliff. KeystoneDB flips the model directly onto Cloudflare Durable Objects.
            </p>

            <div className="compare-grid">
              <div className="compare-col compare-old">
                <h3>One shared cluster</h3>
                <div className="diagram-shared" aria-hidden="true">
                  <div className="diagram-tenants">
                    <span>tenant A</span>
                    <span>tenant B</span>
                    <span>agent #412</span>
                    <span>whale org</span>
                  </div>
                  <div className="diagram-funnel">connection pooler · WHERE tenant_id = ?</div>
                  <div className="diagram-monolith">Shared primary DB (always-on compute)</div>
                </div>
                <ul>
                  <li>Pay for compute 24/7 even when 99% of tenants are asleep.</li>
                  <li>One noisy neighbor degrades latency across everyone else.</li>
                  <li>Outgrow one node and you spend quarters hand-rolling sharding.</li>
                </ul>
              </div>

              <div className="compare-col compare-new">
                <h3>A fleet of self-splitting edge databases</h3>
                <div className="diagram-fleet" aria-hidden="true">
                  <div className="fleet-row">
                    <span className="fleet-pill fleet-idle">tenant A · idle ($0)</span>
                    <span className="fleet-pill fleet-idle">agent #412 · idle ($0)</span>
                  </div>
                  <div className="fleet-row">
                    <span className="fleet-pill fleet-active">tenant B · 1 DO (EU)</span>
                  </div>
                  <div className="fleet-row fleet-split">
                    <span className="fleet-pill fleet-hot">whale · s0</span>
                    <span className="fleet-arrow">→</span>
                    <span className="fleet-pill fleet-hot">whale · s1</span>
                    <span className="fleet-arrow">→</span>
                    <span className="fleet-pill fleet-hot">whale · s2</span>
                  </div>
                </div>
                <ul>
                  <li>Isolated database on first call — hibernates at $0 idle compute.</li>
                  <li>Whale tenants split live across Durable Objects with zero downtime.</li>
                  <li>Jurisdiction pinning travels with every child split fail-closed.</li>
                </ul>
              </div>
            </div>
          </div>
        </section>

        {/* 3. Five Properties of the Architecture (Asymmetric sticky editorial layout) */}
        <section id="architecture" className="band-light arch-band" aria-labelledby="arch-title">
          <div className="container arch-grid">
            <div className="arch-sticky">
              <h2 id="arch-title" className="section-title">
                Five properties of the architecture, not features bolted on.
              </h2>
              <p className="section-lead">
                Every guarantee comes from building directly on Durable Objects instead of
                emulating a legacy server over HTTP.
              </p>
            </div>

            <div className="pillar-stack">
              {ENGINE_PILLARS.map((pillar) => (
                <article className="pillar-row" key={pillar.id}>
                  <div className="pillar-icon">
                    <PillarIcon id={pillar.id} />
                  </div>
                  <div>
                    <h3>{pillar.title}</h3>
                    <p>{pillar.body}</p>
                    <a className="pillar-link" href={pillar.docHref}>
                      {pillar.docLabel}
                    </a>
                  </div>
                </article>
              ))}
            </div>
          </div>
        </section>

        {/* 4. Full-Bleed Dark Obsidian Band: Interactive B-link Live Split */}
        <section id="live-split" className="band-dark split-band" aria-labelledby="split-title">
          <div className="container">
            <div className="band-head-split">
              <h2 id="split-title" className="section-title section-title-dark">
                Watch one Durable Object split itself live.
              </h2>
              <p className="section-lead section-lead-dark">
                When a shard grows past its size or RPS ceiling, KeystoneDB copies the upper half
                into a sibling Durable Object, narrows the left bound atomically, and leaves a
                right-sibling link. Stale Worker isolates chase a single <code>MOVED</code> hint
                and self-heal — zero blocked reads, zero lost writes.
              </p>
            </div>
            <BlinkSimPanel />
          </div>
        </section>

        {/* 5. Use Cases */}
        <section className="band-paper cases-band" aria-labelledby="cases-title">
          <div className="container">
            <h2 id="cases-title" className="section-title">
              One pattern. Every workload that wants isolation.
            </h2>
            <div className="cases-grid">
              {USE_CASES.map((uc) => (
                <article className="case-item" key={uc.title}>
                  <h3>{uc.title}</h3>
                  <p>{uc.body}</p>
                  <code className="case-code">{uc.example}</code>
                </article>
              ))}
            </div>
          </div>
        </section>

        {/* 6. Measured Edge Benchmarks */}
        <section id="benchmarks" className="band-light bench-band" aria-labelledby="benchmarks-title">
          <div className="container">
            <h2 id="benchmarks-title" className="section-title">
              76k RPS reads. 32,000 live watchers per shard.
            </h2>
            <p className="section-lead">
              Hit the owning Durable Object directly for strict linearizability, TTL leases, and
              0 ms-overhead WebSocket fan-out — or layer edge SWR caching for hot reads in 6.3 ms.
            </p>
            <BenchPanel concurrency={concurrency} onSelectConcurrency={setConcurrency} />
            <p className="section-more">
              <a href="/docs/operations/benchmarks/">
                Full benchmarks: 76k RPS reads, 32k-socket watch scale &amp; 1 → 19 live splits →
              </a>
            </p>
          </div>
        </section>

        {/* 7. Quickstart */}
        <section id="quickstart" className="band-paper qs-band" aria-labelledby="qs-title">
          <div className="container">
            <h2 id="qs-title" className="section-title">
              From zero to a database per entity in under a minute.
            </h2>
            <p className="section-lead">
              Run <code>bunx keystonedb create my-db</code>, deploy once to your Cloudflare account,
              and bind it from any Worker over RPC.
            </p>
            <CodePanel
              snippetId={snippetId}
              onSelectSnippet={setSnippetId}
              onCopyCode={(code) => copyAndSay(code, "snippet")}
            />
          </div>
        </section>

        {/* 8. Formal Verification Closing Band */}
        <section className="band-dark proof-band" aria-labelledby="proof-title">
          <div className="container proof-grid">
            <div>
              <h2 id="proof-title" className="section-title section-title-dark">
                Verified before it ever touches production traffic.
              </h2>
              <p className="section-lead section-lead-dark">
                Distributed splits, out-of-order router notices, reverse scans, read caches, and
                Dekker namespace deletion fences are formally modeled in Spock, proved unbounded in
                Z3, and checked against runtime execution traces on every commit.
              </p>
            </div>
            <div className="proof-actions">
              <div className="proof-facts">
                <div>
                  <strong>48</strong>
                  <span>Spock formal models</span>
                </div>
                <div>
                  <strong>2,251</strong>
                  <span>unbounded Z3 proofs</span>
                </div>
                <div>
                  <strong>32,001</strong>
                  <span>live WS / shard · 0 ms overhead</span>
                </div>
              </div>
              <div className="proof-buttons">
                <a className="btn-terracotta" href="/docs/design/formal-verification/">
                  Formal verification docs
                </a>
                <a
                  className="btn-outline-dark"
                  href="https://github.com/leostera/keystonedb/tree/main/spec"
                >
                  Spock specs on GitHub
                </a>
                <a className="btn-outline-dark" href="/llms.txt">
                  /llms.txt
                </a>
              </div>
            </div>
          </div>
        </section>
      </main>

      <footer className="site-footer">
        <div className="container footer-inner">
          <span>
            KeystoneDB · MIT · made with {"<3"} by{" "}
            <a href="https://github.com/leostera">@leostera</a> at{" "}
            <a href="https://cloudflare.com">@cloudflare</a>
          </span>
          <div className="footer-links">
            <a href="https://github.com/leostera/keystonedb">GitHub</a>
            <a href="https://www.npmjs.com/package/keystonedb">npm</a>
            <a href="/llms.txt">/llms.txt</a>
          </div>
        </div>
      </footer>
    </div>
  );
}
