import { useEffect, useState } from "react";
import { CODE_SNIPPETS, type SnippetId } from "./benchmarks";
import { copyText } from "./clipboard";

export function CodePanel() {
  const [snippetId, setSnippetId] = useState<SnippetId>(CODE_SNIPPETS[0]!.id);
  const [copied, setCopied] = useState(false);
  const active = CODE_SNIPPETS.find((s) => s.id === snippetId) ?? CODE_SNIPPETS[0]!;

  useEffect(() => {
    if (!copied) return;
    const t = window.setTimeout(() => setCopied(false), 1600);
    return () => window.clearTimeout(t);
  }, [copied]);

  return (
    <div className="code-panel">
      <div className="code-tabs" role="tablist" aria-label="Quick start files">
        {CODE_SNIPPETS.map((s) => (
          <button
            key={s.id}
            type="button"
            role="tab"
            aria-selected={active.id === s.id}
            className={`code-tab ${active.id === s.id ? "is-active" : ""}`}
            onClick={() => setSnippetId(s.id)}
          >
            {s.label}
          </button>
        ))}
      </div>

      <div className="code-panel-bar">
        <span className="code-panel-meta">
          {active.file} — {active.description}
        </span>
        <button
          type="button"
          className="copy-btn"
          onClick={() => {
            void copyText(active.code).then(() => {
              setCopied(true);
            });
          }}
        >
          {copied ? "Copied" : "Copy"}
        </button>
      </div>

      <pre className="code-panel-pre">
        <code>{active.code}</code>
      </pre>
    </div>
  );
}
