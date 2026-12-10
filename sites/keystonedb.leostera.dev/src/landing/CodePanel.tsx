import { CODE_SNIPPETS, type SnippetId } from "./benchmarks";

export function CodePanel({
  snippetId,
  onSelectSnippet,
  onCopyCode,
}: {
  snippetId: SnippetId;
  onSelectSnippet: (id: SnippetId) => void;
  onCopyCode: (code: string) => void;
}) {
  const active = CODE_SNIPPETS.find((s) => s.id === snippetId) ?? CODE_SNIPPETS[0]!;

  return (
    <div className="quickstart-grid">
      <div className="quickstart-nav" role="tablist" aria-label="Quickstart examples">
        {CODE_SNIPPETS.map((s) => (
          <button
            key={s.id}
            type="button"
            role="tab"
            aria-selected={active.id === s.id}
            className={active.id === s.id ? "qs-tab qs-tab-active" : "qs-tab"}
            onClick={() => onSelectSnippet(s.id)}
          >
            <span className="qs-tab-title">{s.label}</span>
            <span className="qs-tab-desc">{s.description}</span>
          </button>
        ))}
      </div>

      <div className="code-slab">
        <div className="code-slab-head">
          <code>{active.file}</code>
          <button
            type="button"
            className="copy-mini-btn"
            onClick={() => onCopyCode(active.code)}
          >
            Copy
          </button>
        </div>
        <pre className="code-slab-body">
          <code>{active.code}</code>
        </pre>
      </div>
    </div>
  );
}
