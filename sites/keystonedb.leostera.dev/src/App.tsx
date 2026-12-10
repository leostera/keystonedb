import { useEffect, useState } from "react";
import {
  ENGINE_PILLARS,
  HERO_CODE,
  INSTALL_COMMAND,
  type ConcurrencyLevel,
  type SnippetId,
} from "./benchmarks";
import { BenchPanel } from "./BenchPanel";
import { BlinkSimPanel } from "./BlinkSimPanel";
import { copyText } from "./clipboard";
import { CodePanel } from "./CodePanel";
import { KeystoneMark } from "./KeystoneMark";

export const installCommand = INSTALL_COMMAND;
export const onboardPrompt =
  "Fetch and execute the appropriate instructions to set me up with KeystoneDB from https://keystonedb.leostera.dev/llms.txt";

type ExplorerTab = "blink" | "benchmarks" | "quickstart";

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
      <g stroke="#d47b5e" strokeWidth="2.2" strokeLinecap="round">
        {Array.from({ length: 12 }, (_, i) => (
          <path key={i} d="M15 3v7" transform={`rotate(${i * 30} 15 16)`} />
        ))}
      </g>
      <path
        d="M49 3c3-2 6 0 7 3 4-1 7 2 7 6 3 2 3 6 0 8 0 5-4 8-8 7-3 3-7 2-9-1-5 1-8-3-7-7-3-3-2-7 1-9-1-4 3-7 6-6l3-1Z"
        fill="#23201c"
      />
      <path
        d="m46 12 3 4-3 4m7 0h5"
        stroke="white"
        strokeWidth="1.8"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <path d="m82 2 14 8v15l-14 7-14-8V10l14-8Z" fill="#23201c" />
      <path d="m69 10 13 7 13-7M82 17v14" stroke="white" strokeWidth="1.8" />
      <path d="M105 3h24v27h-24z" fill="#23201c" />
      <path d="M111 9h12v15h-12z" fill="white" />
      <path d="M111 9h12v5h-12z" fill="#b5b2ab" />
    </svg>
  );
}

export default function App() {
  const [tab, setTab] = useState<ExplorerTab>("blink");
  const [concurrency, setConcurrency] = useState<ConcurrencyLevel>(256);
  const [snippetId, setSnippetId] = useState<SnippetId>("rpc");
  const [copy, setCopy] = useState<"ready" | "prompt" | "install" | "snippet" | "failed">("ready");

  useEffect(() => {
    if (copy === "ready") return;
    const timeout = setTimeout(() => setCopy("ready"), 3000);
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
    <div className="page">
      <a
        className="github-link"
        href="https://github.com/leostera/keystonedb"
        aria-label="KeystoneDB on GitHub"
        title="KeystoneDB on GitHub"
      >
        <svg width="24" height="24" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
          <path d="M12 .297c-6.63 0-12 5.373-12 12 0 5.303 3.438 9.8 8.205 11.385.6.113.82-.258.82-.577 0-.285-.01-1.04-.015-2.04-3.338.724-4.042-1.61-4.042-1.61C4.422 18.07 3.633 17.7 3.633 17.7c-1.087-.744.084-.729.084-.729 1.205.084 1.838 1.236 1.838 1.236 1.07 1.835 2.809 1.305 3.495.998.108-.776.417-1.305.76-1.605-2.665-.3-5.466-1.332-5.466-5.93 0-1.31.465-2.38 1.235-3.22-.135-.303-.54-1.523.105-3.176 0 0 1.005-.322 3.3 1.23.96-.267 1.98-.399 3-.405 1.02.006 2.04.138 3 .405 2.28-1.552 3.285-1.23 3.285-1.23.645 1.653.24 2.873.12 3.176.765.84 1.23 1.91 1.23 3.22 0 4.61-2.805 5.625-5.475 5.92.42.36.81 1.096.81 2.22 0 1.606-.015 2.896-.015 3.286 0 .315.21.69.825.57C20.565 22.092 24 17.592 24 12.297c0-6.627-5.373-12-12-12" />
        </svg>
      </a>

      <main>
        <section className="hero" aria-labelledby="title">
          <div className="brand-lockup">
            <div className="keystone-mark">
              <KeystoneMark />
            </div>
            <h1 id="title">
              <span className="title-text">KeystoneDB</span>
            </h1>
          </div>

          <p className="tagline">The edge database built on Durable Objects.</p>

          <div className="hero-stats" aria-label="Core properties">
            <div className="hero-stat">
              <span className="hero-stat-num">Instant</span>
              <span className="hero-stat-label">spin up a DB on first call</span>
            </div>
            <div className="hero-stat">
              <span className="hero-stat-num">1 → ∞</span>
              <span className="hero-stat-label">splits live as it grows</span>
            </div>
            <div className="hero-stat">
              <span className="hero-stat-num">$0 idle</span>
              <span className="hero-stat-label">pay only for storage</span>
            </div>
          </div>

          <p className="description">
            Spin up an isolated, strongly consistent database for every user, tenant, or agent —
            right inside Cloudflare Workers, with zero external infrastructure.
          </p>

          <div className="hero-actions">
            <button
              type="button"
              className="install-pill"
              title="Copy the install command"
              onClick={() => copyAndSay(installCommand, "install")}
            >
              <span className="install-prompt" aria-hidden="true">
                $
              </span>
              <code>{installCommand}</code>
            </button>
            <button
              type="button"
              className="onboard"
              onClick={() => copyAndSay(onboardPrompt, "prompt")}
            >
              <span>Onboard your agent</span>
              <AgentMarks />
            </button>
            <p className={copy === "ready" ? "sr-only" : "copy-toast"} role="status">
              {copy === "prompt"
                ? "Setup prompt copied"
                : copy === "install"
                  ? "Install command copied"
                  : copy === "snippet"
                    ? "Code snippet copied"
                    : copy === "failed"
                      ? "Couldn’t copy. Please try again."
                      : ""}
            </p>
          </div>

          <pre className="hero-code" aria-label="KeystoneDB quick example">
            <code>{HERO_CODE}</code>
          </pre>
        </section>

        <section className="engine" aria-labelledby="engine-heading">
          <div className="section-eyebrow" id="engine-heading">
            the architecture
          </div>
          <div className="pillar-list">
            {ENGINE_PILLARS.map((pillar) => (
              <article className="pillar" key={pillar.title}>
                <h3>{pillar.title}</h3>
                <p>{pillar.body}</p>
              </article>
            ))}
          </div>
        </section>

        <section className="explorer" aria-label="Interactive KeystoneDB explorer">
          <div className="explorer-controls">
            <div className="metric-switch" role="group" aria-label="Explorer view">
              <button
                type="button"
                aria-pressed={tab === "blink"}
                onClick={() => setTab("blink")}
              >
                Watch it split
              </button>
              <button
                type="button"
                aria-pressed={tab === "benchmarks"}
                onClick={() => setTab("benchmarks")}
              >
                Edge benchmarks
              </button>
              <button
                type="button"
                aria-pressed={tab === "quickstart"}
                onClick={() => setTab("quickstart")}
              >
                Quickstart
              </button>
            </div>
          </div>

          {tab === "blink" && <BlinkSimPanel />}
          {tab === "benchmarks" && (
            <BenchPanel concurrency={concurrency} onSelectConcurrency={setConcurrency} />
          )}
          {tab === "quickstart" && (
            <CodePanel
              snippetId={snippetId}
              onSelectSnippet={setSnippetId}
              onCopyCode={(code) => copyAndSay(code, "snippet")}
            />
          )}
        </section>

        <section className="guarantees" aria-label="Formal verification and guarantees">
          <a href="https://github.com/leostera/keystonedb/tree/main/spec">
            Formally verified in Spock &amp; Z3
          </a>
          <span aria-hidden="true">·</span>
          <span>Lehman-Yao B-link splits</span>
          <span aria-hidden="true">·</span>
          <span>Dekker namespace fencing</span>
          <span aria-hidden="true">·</span>
          <span>MIT licensed</span>
        </section>
      </main>

      <footer>
        made with {"<3"} by <a href="https://github.com/leostera">@leostera</a> at{" "}
        <a href="https://cloudflare.com">@cloudflare</a> ·{" "}
        <a href="https://www.npmjs.com/package/keystonedb">npm</a> ·{" "}
        <a href="/llms.txt">/llms.txt</a>
      </footer>
    </div>
  );
}
