import { useMemo, useState } from "react";
import type { GraphResult, Payment } from "./types";
import { money } from "./PaymentsTable";
import { Tooltip } from "./Tooltip";

export function Graph({
  payments,
  result,
  source,
}: {
  payments: Payment[];
  result?: GraphResult;
  source?: string;
}) {
  const [selected, setSelected] = useState("");
  const [hovered, setHovered] = useState("");
  const [zoom, setZoom] = useState(1);
  const graph = useMemo(() => {
    const cycleIds = new Set(result?.cycles.flat() || []);
    const links = cycleIds.size
      ? payments.filter(
          (payment) =>
            cycleIds.has(payment.source_account_id) &&
            cycleIds.has(payment.destination_account_id),
        )
      : payments;
    const ids = [
      ...new Set(
        links.flatMap((payment) => [
          payment.source_account_id,
          payment.destination_account_id,
        ]),
      ),
    ].slice(0, 12);
    const nodes = ids.map((id, index) => {
      const angle = (2 * Math.PI * index) / ids.length - Math.PI / 2;
      return {
        id,
        x: 290 + Math.cos(angle) * 184,
        y: 174 + Math.sin(angle) * 116,
      };
    });
    return {
      nodes,
      links: links.filter(
        (payment) =>
          ids.includes(payment.source_account_id) &&
          ids.includes(payment.destination_account_id),
      ),
    };
  }, [payments, result]);
  const inspected = hovered || selected;
  const related = graph.links.filter(
    (payment) =>
      payment.source_account_id === inspected ||
      payment.destination_account_id === inspected,
  );
  return (
    <section className="panel graph-panel">
      <div className="section-heading">
        <div>
          <h2>Ring & account-link analysis</h2>
          <p>
            {result
              ? `${result.cycles.length} bounded cycles · ${result.linked_accounts.length} linked accounts`
              : "Core graph enrichment before the agent drafts a case"}
          </p>
        </div>
        <span className="badge amber">
          {result
            ? result.provider === "puppygraph"
              ? "PuppyGraph"
              : "Dummy PuppyGraph"
            : "Graph not queried"}
        </span>
      </div>
      <div className="graph-canvas">
        <svg
          viewBox="0 0 580 350"
          role="group"
          aria-label={`${result?.provider || "dummy"} graph projection of synthetic payments, at most 12 visible accounts. Select an account to inspect its local payment links.`}
        >
          <defs>
            <marker
              id="arrow"
              markerWidth="7"
              markerHeight="7"
              refX="24"
              refY="3"
              orient="auto"
              markerUnits="strokeWidth"
            >
              <path d="M0,0 L0,6 L6,3 z" fill="#8a99ae" />
            </marker>
          </defs>
          <g
            transform={`translate(${290 * (1 - zoom)} ${175 * (1 - zoom)}) scale(${zoom})`}
          >
            {graph.links.map((payment) => {
              const start = graph.nodes.find(
                (node) => node.id === payment.source_account_id,
              )!;
              const end = graph.nodes.find(
                (node) => node.id === payment.destination_account_id,
              )!;
              return (
                <line
                  key={payment.event_id}
                  x1={start.x}
                  y1={start.y}
                  x2={end.x}
                  y2={end.y}
                  className={
                    inspected &&
                    (payment.source_account_id === inspected ||
                      payment.destination_account_id === inspected)
                      ? "edge active"
                      : "edge"
                  }
                  markerEnd="url(#arrow)"
                />
              );
            })}
            {graph.nodes.map((node) => {
              const outgoing = graph.links.filter(
                (payment) => payment.source_account_id === node.id,
              );
              const incoming = graph.links.filter(
                (payment) => payment.destination_account_id === node.id,
              );
              return (
                <Tooltip
                  key={node.id}
                  content={`${node.id}: ${incoming.length} incoming and ${outgoing.length} outgoing visible transfers, ${money([...incoming, ...outgoing].reduce((sum, payment) => sum + payment.amount, 0))} linked volume. Click or press Enter to pin details. This bounded projection is not proof of wrongdoing.`}
                >
                  <g
                    className="graph-node"
                    role="button"
                    tabIndex={0}
                    aria-label={`Inspect ${node.id}`}
                    aria-pressed={selected === node.id}
                    onMouseEnter={() => setHovered(node.id)}
                    onMouseLeave={() => setHovered("")}
                    onFocus={() => setHovered(node.id)}
                    onBlur={() => setHovered("")}
                    onClick={() => setSelected(node.id)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" || event.key === " ") {
                        event.preventDefault();
                        setSelected(node.id);
                      }
                    }}
                  >
                    <circle
                      cx={node.x}
                      cy={node.y}
                      r={inspected === node.id ? 21 : 18}
                      className={
                        node.id.startsWith("SYN-B")
                          ? "node intermediary"
                          : "node hub"
                      }
                    />
                    <text x={node.x} y={node.y + 4} className="node-glyph">
                      {node.id.slice(4, 5)}
                    </text>
                    <text x={node.x} y={node.y + 36} className="node-label">
                      {node.id}
                    </text>
                  </g>
                </Tooltip>
              );
            })}
          </g>
        </svg>
        {!graph.nodes.length && (
          <p className="graph-no-data">
            Generate a synthetic batch to explore account links.
          </p>
        )}
        <div className="zoom-controls">
          <Tooltip content="Zoom out to see the account-link projection at a smaller scale.">
            <button
              aria-label="Zoom out graph"
              disabled={zoom <= 0.8}
              onClick={() => setZoom((value) => Math.max(0.8, value - 0.1))}
            >
              −
            </button>
          </Tooltip>
          <Tooltip content="Reset the graph to its original scale.">
            <button onClick={() => setZoom(1)} aria-label="Reset graph zoom">
              {Math.round(zoom * 100)}%
            </button>
          </Tooltip>
          <Tooltip content="Zoom in to inspect account nodes and directed payment links.">
            <button
              aria-label="Zoom in graph"
              disabled={zoom >= 1.4}
              onClick={() => setZoom((value) => Math.min(1.4, value + 0.1))}
            >
              +
            </button>
          </Tooltip>
        </div>
      </div>
      <div className="graph-footer">
        <span>
          <i className="legend-dot orange" />
          Hub account
        </span>
        <span>
          <i className="legend-dot blue" />
          Intermediary
        </span>
        <span>
          {graph.nodes.length} accounts · {graph.links.length} transfers
        </span>
      </div>
      <div className="graph-inspector" aria-live="polite">
        {inspected ? (
          <>
            <strong>
              {inspected}
              {hovered ? " · preview" : " · pinned"}
            </strong>
            <span>
              {related.length} links ·{" "}
              {money(related.reduce((sum, payment) => sum + payment.amount, 0))}{" "}
              visible linked volume
            </span>
          </>
        ) : (
          <span>
            {result?.provider === "puppygraph"
              ? "Engine query result."
              : "Authorized dummy graph."}{" "}
            At most 12 visible nodes. Cycles are structural signals, not proof.{" "}
            Hover, focus or tap an account to inspect its visible transfers.
          </span>
        )}
      </div>
      {source && (
        <p className="chart-note">
          {source} · graph evidence is independent of payment table filters.
        </p>
      )}
    </section>
  );
}
