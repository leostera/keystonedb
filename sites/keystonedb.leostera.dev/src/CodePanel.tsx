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
    <figure className="panel-card">
      <figcaption className="panel-head">
        <div>
          <h2>TypeScript-first Workers API</h2>
          <p className="panel-sub">{active.file}</p>
        </div>
        <div className="pill-switch" role="group" aria-label="Code example">
          {CODE_SNIPPETS.map((s) => (
            <button
              key={s.id}
              type="button"
              aria-pressed={active.id === s.id}
              onClick={() => onSelectSnippet(s.id)}
            >
              {s.label}
            </button>
          ))}
        </div>
      </figcaption>

      <pre className="code-block">
        <code>{active.code}</code>
      </pre>

      <div className="config-bar">
        <span className="config-label">MIT · TypeScript strict · Zero external DBs</span>
        <button
          type="button"
          className="config-snippet"
          onClick={() => onCopyCode(active.code)}
        >
          Copy snippet
        </button>
      </div>
    </figure>
  );
}
