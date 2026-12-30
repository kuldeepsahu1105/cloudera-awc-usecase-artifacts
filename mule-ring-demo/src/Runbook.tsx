import { useMemo } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import {
  ArrowDown,
  ArrowRight,
  BookOpen,
  Download,
  FileCode2,
} from "lucide-react";
import { guideSections, sectionId } from "./guide";
import { downloadText } from "./download";

function EvidencePath() {
  const stages = [
    ["Web app", "Stage synthetic payments"],
    ["CSM", "Stream payment events"],
    ["CSA", "Flag fan-in / fan-out"],
    ["Harmony + Lakehouse", "Govern and query evidence"],
    ["PuppyGraph", "Enrich with ring patterns"],
    ["Agent Studio", "Draft the case file"],
    ["Investigator", "Review and approve"],
  ];
  return (
    <div className="guide-architecture" aria-label="AWC evidence path">
      <h3>The path from payment to investigator</h3>
      <ol>
        {stages.map(([name, description], index) => (
          <li key={name}>
            <div>
              <strong>{name}</strong>
              <span>{description}</span>
            </div>
            {index < stages.length - 1 && (
              <ArrowRight size={17} aria-hidden="true" />
            )}
          </li>
        ))}
      </ol>
      <p>
        CSA writes governed Iceberg evidence and a separate Kafka alert stream.
        The app combines both before the core graph and case-agent steps.
      </p>
    </div>
  );
}

export function Runbook({
  markdown,
  onArtifact,
  busy,
}: {
  markdown: string;
  onArtifact: (name: string) => void;
  busy: boolean;
}) {
  const sections = useMemo(() => guideSections(markdown), [markdown]);
  return (
    <details className="formatted-runbook" open>
      <summary>
        <BookOpen size={18} />
        <span>AWC setup & integration guide</span>
        <ArrowDown size={16} />
      </summary>
      <div className="guide-toolbar">
        <p>Deployment steps, service contracts and operational checks</p>
        <button
          className="secondary-button"
          onClick={() => downloadText("AWC_SETUP.md", markdown)}
        >
          <Download size={14} />
          Download Markdown
        </button>
      </div>
      <div className="guide-layout">
        <nav className="guide-contents" aria-label="Setup guide sections">
          <h3>In this guide</h3>
          {sections.map((section) => (
            <a key={section.id} href={`#${section.id}`}>
              {section.title}
            </a>
          ))}
        </nav>
        <article className="guide-article">
          <Markdown
            remarkPlugins={[remarkGfm]}
            components={{
              h1: ({ children }) => <h2 className="guide-title">{children}</h2>,
              h2: ({ children }) => (
                <h2 id={sectionId(String(children))}>{children}</h2>
              ),
              table: ({ children }) => (
                <div className="guide-table-scroll">
                  <table>{children}</table>
                </div>
              ),
              pre: ({ children }) => (
                <div className="guide-code-block">{children}</div>
              ),
              code: ({ className, children }) =>
                className === "language-mermaid" ? (
                  <EvidencePath />
                ) : (
                  <code className={className}>{children}</code>
                ),
              a: ({ href, children }) =>
                href?.startsWith("../integrations/") ? (
                  <button
                    className="guide-file-link"
                    disabled={busy}
                    onClick={() => onArtifact(href.split("/").at(-1)!)}
                  >
                    <FileCode2 size={14} />
                    {children}
                  </button>
                ) : (
                  <a
                    href={href}
                    target={href?.startsWith("https://") ? "_blank" : undefined}
                    rel="noreferrer"
                  >
                    {children}
                  </a>
                ),
            }}
          >
            {markdown}
          </Markdown>
        </article>
      </div>
    </details>
  );
}
