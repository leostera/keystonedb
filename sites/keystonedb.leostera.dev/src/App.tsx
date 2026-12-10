import { useEffect, useState } from "react";
import { BenchPanel } from "./BenchPanel";
import { CodePanel } from "./CodePanel";
import { copyText } from "./clipboard";
import { ArchitectureWalkthrough } from "./walkthroughs/ArchitectureWalkthrough";

const INSTALL_CMD = "bun add keystonedb";

const HERO_SNIPPET = `import type { KeystoneService } from "keystonedb/server";

interface Env {
  KEYSTONE: Service<KeystoneService>;
}

export default {
  async fetch(req: Request, env: Env) {
    const url = new URL(req.url);
    const tenant = url.searchParams.get("org") ?? "acme";

    // Isolated DB per tenant. Sleeps at $0 when idle,
    // splits across Durable Objects if it grows.
    using db = env.KEYSTONE.open(tenant, {
      jurisdiction: "eu",
    });

    await db.put(
      ["user", "alice"],
      { role: "admin" },
      { ifAbsent: true },
    );

    const page = await db.scan({
      prefix: ["user"],
      limit: 50,
    });

    return Response.json(page.items);
  },
};`;

const CAPABILITY_ROWS = [
  {
    need: "Give every user, tenant, or agent its own isolated database",
    solution: "env.KEYSTONE.open(table)",
    detail: "Spins up on first call with no provisioning step and sleeps at $0 compute when idle.",
    href: "/docs/get-started/introduction/",
  },
  {
    need: "Grow past one Durable Object's 10 GB storage or throughput ceiling",
    solution: "Automatic B-link live splits",
    detail: "Splits hot or large shards in three phases while reads keep running without interruption.",
    href: "/docs/design/splits-and-routing/",
  },
  {
    need: "Query records by email, slug, tag, or substring search",
    solution: "KeystoneIndexedTable",
    detail: "Transactional outbox + Lamport version fencing keeps secondary indexes consistent across splits.",
    href: "/docs/design/secondary-indexes/",
  },
  {
    need: "Delete an entire tenant cleanly without distributed locks",
    solution: "Dekker generation fencing",
    detail: "Write-then-read CAS protocol guarantees no racing create can leave an orphaned row.",
    href: "/docs/design/consistency-and-scans/",
  },
  {
    need: "Serve 10k–76k RPS on hot keys without hammering a single shard",
    solution: "KeystoneReadCache & edge SWR",
    detail: "Keep strict linearizability for writes and offload up to 99.8% of hot reads to the edge.",
    href: "/docs/design/caching/",
  },
  {
    need: "Keep European or FedRAMP customer data strictly inside a region",
    solution: "Fail-closed jurisdictions",
    detail: "Jurisdiction tags persist in shard metadata and propagate automatically into every child split.",
    href: "/docs/design/jurisdictions/",
  },
] as const;

const DEEP_DIVES = [
  {
    title: "B-link splits & routing",
    href: "/docs/design/splits-and-routing/",
    summary:
      "Walk through the 3-phase split protocol step by step, see what breaks if a copy crashes mid-flight, and how stale isolates self-heal via MOVED.",
    tag: "Interactive walkthrough",
  },
  {
    title: "Secondary indexes & outbox",
    href: "/docs/design/secondary-indexes/",
    summary:
      "See how primary writes append to keystone_outbox atomically, how Lamport versions fence out-of-order replays, and how bounded backpressure protects storage.",
    tag: "Interactive walkthrough",
  },
  {
    title: "Consistency, scans & fences",
    href: "/docs/design/consistency-and-scans/",
    summary:
      "Understand forward and reverse pagination across live splits, plus lock-free Dekker namespace deletion without two-phase commit.",
    tag: "Interactive walkthrough",
  },
  {
    title: "Data model & tuple encoding",
    href: "/docs/design/data-model/",
    summary:
      "How numbers, strings, booleans, and nested arrays encode into byte-comparable keys so memcmp equals semantic sort order.",
    tag: "Design guide",
  },
] as const;

const CONTRACT_ITEMS = [
  {
    title: "Linearizable point operations",
    body: "Every get, put, rm, and compare-and-swap executes inside the owning Durable Object's single-threaded SQLite transaction. There are no stale primaries or read replicas on the default path.",
  },
  {
    title: "Reads stay live during splits",
    body: "Only writes targeting the upper half of a splitting shard pause briefly while the sibling receives its copy. KeystoneClient retries them transparently and updates its route cache from MOVED hints.",
  },
  {
    title: "Eventual, version-fenced secondary indexes",
    body: "Secondary indexes update asynchronously via a transactional outbox and Lamport clocks. They never lose updates or regress to older values, and bounded backpressure fails writes closed if an index falls behind.",
  },
  {
    title: "Formally verified core protocols",
    body: "Shard splits, monotonic routing, outbox replay, read-cache invalidation, and Dekker deletion are modeled in Spock and checked with 2,059 Z3 proofs plus fault-injected simulation tests.",
  },
] as const;

export function App() {
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    if (!copied) return;
    const t = window.setTimeout(() => setCopied(false), 1800);
    return () => window.clearTimeout(t);
  }, [copied]);

  return (
    <div className="page">
      <header className="topbar">
        <div className="container topbar-inner">
          <a className="brand" href="#top" aria-label="KeystoneDB home">
            <img src="/keystonedb.svg" width={24} height={24} alt="" aria-hidden="true" />
            <span className="brand-name">KeystoneDB</span>
          </a>

          <nav className="topnav" aria-label="Primary navigation">
            <a href="/docs/get-started/introduction/">Docs</a>
            <a href="#architecture">Architecture</a>
            <a href="#benchmarks">Benchmarks</a>
            <a href="#quickstart">Quick Start</a>
          </nav>

          <div className="top-actions">
            <a
              className="top-link"
              href="https://github.com/leostera/keystonedb"
              target="_blank"
              rel="noopener noreferrer"
            >
              GitHub ↗
            </a>
          </div>
        </div>
      </header>

      <main id="top">
        <section className="hero">
          <div className="container hero-grid">
            <div className="hero-copy">
              <p className="eyebrow">Open-source edge database · Cloudflare Durable Objects</p>
              <h1>An edge database built on Durable Objects.</h1>
              <p className="lead">
                Create a strongly consistent, isolated database for every user, workspace, or AI
                agent with one line of code. Each database starts on a single Durable Object,
                hibernates at <strong>$0 compute</strong> when idle, and splits automatically across
                more objects if it ever outgrows one.
              </p>

              <div className="hero-actions">
                <a className="btn-primary" href="/docs/get-started/introduction/">
                  Read the docs →
                </a>
                <a className="btn-secondary" href="#quickstart">
                  Quick start
                </a>
              </div>

              <div className="install-row">
                <div className="install-pill">
                  <code>{INSTALL_CMD}</code>
                  <button
                    type="button"
                    className="copy-btn"
                    onClick={() => {
                      void copyText(INSTALL_CMD).then(() => {
                        setCopied(true);
                      });
                    }}
                  >
                    {copied ? "Copied" : "Copy"}
                  </button>
                </div>
                <span className="install-note">TypeScript · Workers RPC · MIT</span>
              </div>
            </div>

            <div className="hero-code-card" aria-label="Quick usage example">
              <div className="code-card-head">
                <span className="code-card-file">src/worker.ts</span>
                <span className="code-card-tag">Workers RPC</span>
              </div>
              <pre className="code-card-body">
                <code>{HERO_SNIPPET}</code>
              </pre>
            </div>
          </div>
        </section>

        <section className="band band-subtle">
          <div className="container narrow-wide">
            <header className="section-head">
              <h2>Small primitives that grow with your data</h2>
              <p>
                Durable Objects already give you single-threaded consistency and zero idle cost.
                KeystoneDB adds the ordered key-value model, live sharding, pagination, and
                secondary indexes you need once an application moves beyond toy scale.
              </p>
            </header>

            <div className="cap-table-wrap">
              <table className="cap-table">
                <thead>
                  <tr>
                    <th scope="col">When you need to…</th>
                    <th scope="col">Reach for…</th>
                    <th scope="col">How it behaves</th>
                  </tr>
                </thead>
                <tbody>
                  {CAPABILITY_ROWS.map((row) => (
                    <tr key={row.solution}>
                      <td>{row.need}</td>
                      <td>
                        <a className="table-link" href={row.href}>
                          {row.solution}
                        </a>
                      </td>
                      <td className="table-muted">{row.detail}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </section>

        <section className="band" id="architecture">
          <div className="container narrow-wide">
            <header className="section-head">
              <h2>How a request moves through KeystoneDB</h2>
              <p>
                In the common case, a Worker resolves the owning shard from its in-memory route
                cache and talks directly to that Durable Object in one RPC. Switch scenarios below
                or step through with your arrow keys to see what stays durable on disk versus what
                lives only in isolate memory.
              </p>
            </header>

            <ArchitectureWalkthrough id="overview" />

            <div className="deep-grid">
              {DEEP_DIVES.map((item) => (
                <a className="deep-card" href={item.href} key={item.href}>
                  <span className="deep-tag">{item.tag}</span>
                  <h3>{item.title} →</h3>
                  <p>{item.summary}</p>
                </a>
              ))}
            </div>
          </div>
        </section>

        <section className="band band-subtle" id="benchmarks">
          <div className="container narrow-wide">
            <header className="section-head">
              <h2>Measured on Cloudflare's edge</h2>
              <p>
                Real client-perceived latency and throughput measured from Western Europe load
                generators against deployed Workers and Durable Objects — including a live 1 → 19
                shard split storm and head-to-head edge caching tests.{" "}
                <a className="inline-link" href="/docs/operations/benchmarks/">
                  Read the full benchmark report →
                </a>
              </p>
            </header>

            <BenchPanel />
          </div>
        </section>

        <section className="band" id="quickstart">
          <div className="container narrow-wide">
            <header className="section-head">
              <h2>Get started in three files</h2>
              <p>
                Export KeystoneDB's Durable Objects and service entrypoint from your Worker, bind
                the service in your config, and open any database by name.{" "}
                <a className="inline-link" href="/docs/get-started/quickstart/">
                  Follow the full quick start →
                </a>
              </p>
            </header>

            <CodePanel />
          </div>
        </section>

        <section className="band band-subtle" id="contract">
          <div className="container narrow-wide">
            <header className="section-head">
              <h2>Know the contract</h2>
              <p>
                KeystoneDB is explicit about what is strongly consistent, what happens during a
                live split, and where eventual consistency applies.
              </p>
            </header>

            <div className="contract-grid">
              {CONTRACT_ITEMS.map((item) => (
                <article className="contract-card" key={item.title}>
                  <h3>{item.title}</h3>
                  <p>{item.body}</p>
                </article>
              ))}
            </div>

            <div className="closing-links">
              <a className="btn-primary" href="/docs/get-started/introduction/">
                Read the documentation →
              </a>
              <a className="btn-secondary" href="/docs/design/formal-verification/">
                Inspect the formal proofs
              </a>
              <a className="btn-secondary" href="/llms.txt">
                /llms.txt for agents
              </a>
            </div>
          </div>
        </section>
      </main>

      <footer className="footer">
        <div className="container footer-inner">
          <div className="footer-brand">
            <img src="/keystonedb.svg" width={18} height={18} alt="" aria-hidden="true" />
            <span>KeystoneDB · MIT License</span>
          </div>
          <div className="footer-links">
            <a href="/docs/get-started/introduction/">Docs</a>
            <a href="/docs/design/overview/">Architecture</a>
            <a href="/docs/operations/benchmarks/">Benchmarks</a>
            <a href="/llms.txt">llms.txt</a>
            <a
              href="https://github.com/leostera/keystonedb"
              target="_blank"
              rel="noopener noreferrer"
            >
              GitHub
            </a>
            <a
              href="https://www.npmjs.com/package/keystonedb"
              target="_blank"
              rel="noopener noreferrer"
            >
              npm
            </a>
          </div>
        </div>
      </footer>
    </div>
  );
}
