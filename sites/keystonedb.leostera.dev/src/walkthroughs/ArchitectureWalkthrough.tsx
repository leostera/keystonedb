import { useEffect, useId, useMemo, useRef, useState } from "react";
import {
  WALKTHROUGHS,
  type DiagramEdge,
  type DiagramNode,
  type WalkthroughModel,
} from "./data";
import "./walkthrough.css";

interface ArchitectureWalkthroughProps {
  readonly id: WalkthroughModel["id"];
  /** Optional default scenario ID */
  readonly initialScenarioId?: string;
}

interface Point {
  readonly x: number;
  readonly y: number;
}

function edgeGeometry(from: DiagramNode, to: DiagramNode, curve = 0): {
  path: string;
  labelX: number;
  labelY: number;
} {
  const fx = from.x + from.w / 2;
  const fy = from.y + from.h / 2;
  const tx = to.x + to.w / 2;
  const ty = to.y + to.h / 2;
  const dx = tx - fx;
  const dy = ty - fy;

  let start: Point;
  let end: Point;

  if (Math.abs(dx) >= Math.abs(dy)) {
    start = { x: dx >= 0 ? from.x + from.w : from.x, y: fy };
    end = { x: dx >= 0 ? to.x : to.x + to.w, y: ty };
  } else {
    start = { x: fx, y: dy >= 0 ? from.y + from.h : from.y };
    end = { x: tx, y: dy >= 0 ? to.y : to.y + to.h };
  }

  const mx = (start.x + end.x) / 2;
  const my = (start.y + end.y) / 2;

  if (curve === 0) {
    return {
      path: `M ${start.x} ${start.y} L ${end.x} ${end.y}`,
      labelX: mx,
      labelY: my - 8,
    };
  }

  const len = Math.hypot(end.x - start.x, end.y - start.y) || 1;
  const nx = -(end.y - start.y) / len;
  const ny = (end.x - start.x) / len;
  const cx = mx + nx * curve;
  const cy = my + ny * curve;

  return {
    path: `M ${start.x} ${start.y} Q ${cx} ${cy} ${end.x} ${end.y}`,
    labelX: mx + nx * (curve * 0.62),
    labelY: my + ny * (curve * 0.62) - 4,
  };
}

function DiagramSvg({
  model,
  activeNodes,
  activeEdges,
  status,
  onSelectNode,
}: {
  readonly model: WalkthroughModel;
  readonly activeNodes: ReadonlySet<string>;
  readonly activeEdges: ReadonlySet<string>;
  readonly status: "normal" | "warn" | "recover" | "done";
  readonly onSelectNode: (nodeId: string) => void;
}) {
  const markerPrefix = useId().replace(/:/g, "");
  const nodeMap = useMemo(() => {
    const map = new Map<string, DiagramNode>();
    for (const node of model.nodes) {
      map.set(node.id, node);
    }
    return map;
  }, [model.nodes]);

  return (
    <svg
      className="kw-svg"
      viewBox={`0 0 ${model.width} ${model.height}`}
      role="img"
      aria-label={model.title}
    >
      <defs>
        <marker
          id={`${markerPrefix}-idle`}
          viewBox="0 0 10 10"
          refX="8.5"
          refY="5"
          markerWidth="6"
          markerHeight="6"
          orient="auto-start-reverse"
        >
          <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kw-arrow-idle" />
        </marker>
        <marker
          id={`${markerPrefix}-active`}
          viewBox="0 0 10 10"
          refX="8.5"
          refY="5"
          markerWidth="6.5"
          markerHeight="6.5"
          orient="auto-start-reverse"
        >
          <path d="M 0 1.5 L 9 5 L 0 8.5 z" className={`kw-arrow-active is-${status}`} />
        </marker>
      </defs>

      <g className="kw-edges">
        {model.edges.map((edge: DiagramEdge) => {
          const from = nodeMap.get(edge.from);
          const to = nodeMap.get(edge.to);
          if (!from || !to) return null;
          const active = activeEdges.has(edge.id);
          const geom = edgeGeometry(from, to, edge.curve ?? 0);
          return (
            <g key={edge.id} className={`kw-edge ${active ? `is-active is-${status}` : ""}`}>
              <path
                d={geom.path}
                fill="none"
                strokeDasharray={edge.dashed ? "4 4" : undefined}
                markerEnd={`url(#${markerPrefix}-${active ? "active" : "idle"})`}
              />
            </g>
          );
        })}
      </g>

      <g className="kw-nodes">
        {model.nodes.map((node) => {
          const active = activeNodes.has(node.id);
          return (
            <g
              key={node.id}
              className={`kw-node is-${node.kind} ${active ? `is-active is-${status}` : ""}`}
              onClick={() => onSelectNode(node.id)}
              role="button"
              tabIndex={0}
              aria-label={`Jump to step involving ${node.label}`}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  onSelectNode(node.id);
                }
              }}
            >
              <rect x={node.x} y={node.y} width={node.w} height={node.h} rx={8} />
              <text className="kw-node-title" x={node.x + node.w / 2} y={node.y + 28} textAnchor="middle">
                {node.label}
              </text>
              <text className="kw-node-sub" x={node.x + node.w / 2} y={node.y + 47} textAnchor="middle">
                {node.sublabel}
              </text>
            </g>
          );
        })}
      </g>

      <g className="kw-edge-labels">
        {model.edges.map((edge: DiagramEdge) => {
          const from = nodeMap.get(edge.from);
          const to = nodeMap.get(edge.to);
          if (!from || !to) return null;
          const active = activeEdges.has(edge.id);
          const geom = edgeGeometry(from, to, edge.curve ?? 0);
          return (
            <text
              key={edge.id}
              className={`kw-edge-label ${active ? `is-active is-${status}` : ""}`}
              x={geom.labelX}
              y={geom.labelY}
              textAnchor="middle"
            >
              {edge.label}
            </text>
          );
        })}
      </g>
    </svg>
  );
}

export function ArchitectureWalkthrough({ id, initialScenarioId }: ArchitectureWalkthroughProps) {
  const model = WALKTHROUGHS[id];
  const initialIndex = Math.max(
    0,
    model.scenarios.findIndex((s) => s.id === initialScenarioId),
  );
  const [scenarioIdx, setScenarioIdx] = useState(initialIndex);
  const [stepIdx, setStepIdx] = useState(0);
  const [expanded, setExpanded] = useState(false);
  const rootRef = useRef<HTMLElement>(null);

  const scenario = model.scenarios[scenarioIdx] ?? model.scenarios[0]!;
  const step = scenario.steps[stepIdx] ?? scenario.steps[0]!;

  const activeNodes = useMemo(() => new Set(step.activeNodes), [step.activeNodes]);
  const activeEdges = useMemo(() => new Set(step.activeEdges), [step.activeEdges]);
  const codeLines = useMemo(() => model.sourceCode.split("\n"), [model.sourceCode]);

  const canPrev = stepIdx > 0;
  const canNext = stepIdx < scenario.steps.length - 1;

  function goPrev() {
    setStepIdx((i) => Math.max(0, i - 1));
  }

  function goNext() {
    setStepIdx((i) => Math.min(scenario.steps.length - 1, i + 1));
  }

  function handleSelectNode(nodeId: string) {
    const match = scenario.steps.findIndex((s) => s.activeNodes.includes(nodeId));
    if (match >= 0) {
      setStepIdx(match);
    }
  }

  function handleSelectLine(lineNum: number) {
    const match = scenario.steps.findIndex(
      (s) => lineNum >= s.lines[0] && lineNum <= s.lines[1],
    );
    if (match >= 0) {
      setStepIdx(match);
    }
  }

  useEffect(() => {
    if (!expanded) return;
    function onKey(e: KeyboardEvent) {
      if (e.key === "Escape") setExpanded(false);
      if (e.key === "ArrowLeft") setStepIdx((i) => Math.max(0, i - 1));
      if (e.key === "ArrowRight") {
        setStepIdx((i) => Math.min(scenario.steps.length - 1, i + 1));
      }
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [expanded, scenario.steps.length]);

  const content = (
    <div className="kw-surface">
      <div className="kw-toolbar">
        <div className="kw-toolbar-left">
          <strong className="kw-title">{model.title}</strong>
          {model.scenarios.length > 1 ? (
            <label className="kw-scenario-wrap">
              <span className="kw-sr-only">Scenario</span>
              <select
                className="kw-select"
                value={scenario.id}
                onChange={(e) => {
                  const idx = model.scenarios.findIndex((s) => s.id === e.target.value);
                  if (idx >= 0) {
                    setScenarioIdx(idx);
                    setStepIdx(0);
                  }
                }}
              >
                {model.scenarios.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.title}
                  </option>
                ))}
              </select>
            </label>
          ) : null}
        </div>
        <button
          type="button"
          className="kw-expand-btn"
          onClick={() => setExpanded((v) => !v)}
          aria-expanded={expanded}
        >
          {expanded ? "Close ×" : "Expand ↗"}
        </button>
      </div>

      <div className="kw-grid">
        <div className="kw-left">
          <div className="kw-canvas">
            <DiagramSvg
              model={model}
              activeNodes={activeNodes}
              activeEdges={activeEdges}
              status={step.status}
              onSelectNode={handleSelectNode}
            />
          </div>

          <div className={`kw-step-card is-${step.status}`}>
            <div className="kw-step-head">
              <p className="kw-step-title" role="status" aria-live="polite">
                <span className="kw-step-count">
                  {stepIdx + 1}/{scenario.steps.length}
                </span>
                {step.title}
              </p>
              <div className="kw-controls">
                <button
                  type="button"
                  onClick={goPrev}
                  disabled={!canPrev}
                  aria-label="Previous step"
                  title="Previous step (←)"
                >
                  ←
                </button>
                <button
                  type="button"
                  onClick={goNext}
                  disabled={!canNext}
                  aria-label="Next step"
                  title="Next step (→)"
                >
                  →
                </button>
              </div>
            </div>

            <p className="kw-step-desc">{step.description}</p>

            <dl className="kw-state-grid">
              <div>
                <dt>Durable state</dt>
                <dd>{step.durable}</dd>
              </div>
              <div>
                <dt>In memory</dt>
                <dd>{step.volatile}</dd>
              </div>
            </dl>
          </div>
        </div>

        <div className="kw-right">
          <div className="kw-source-bar">
            <span className="kw-source-file">{model.sourceFile}</span>
            <a
              className="kw-source-link"
              href={`${model.sourceUrl}`}
              target="_blank"
              rel="noopener noreferrer"
            >
              Source ↗
            </a>
          </div>
          <div className="kw-code-scroll">
            <pre className="kw-code">
              <code>
                {codeLines.map((line, idx) => {
                  const num = idx + 1;
                  const highlighted = num >= step.lines[0] && num <= step.lines[1];
                  const linked = scenario.steps.some(
                    (s) => num >= s.lines[0] && num <= s.lines[1],
                  );
                  return (
                    <span
                      key={num}
                      className={`kw-line ${highlighted ? "is-highlighted" : ""} ${linked ? "is-linked" : ""}`}
                      onClick={linked ? () => handleSelectLine(num) : undefined}
                    >
                      <span className="kw-ln" aria-hidden="true">
                        {num}
                      </span>
                      <span className="kw-lc">{line || " "}</span>
                    </span>
                  );
                })}
              </code>
            </pre>
          </div>
        </div>
      </div>
    </div>
  );

  return (
    <section
      ref={rootRef}
      className="kw-root not-content"
      aria-label={model.title}
      onKeyDown={(e) => {
        if (expanded) return;
        if (e.key === "ArrowLeft" && canPrev) {
          e.preventDefault();
          goPrev();
        } else if (e.key === "ArrowRight" && canNext) {
          e.preventDefault();
          goNext();
        }
      }}
    >
      {expanded ? (
        <div className="kw-modal-backdrop" role="dialog" aria-modal="true" aria-label={model.title}>
          <div className="kw-modal">{content}</div>
        </div>
      ) : (
        content
      )}
    </section>
  );
}
