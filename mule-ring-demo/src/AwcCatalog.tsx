import { useState } from "react";
import type { Service } from "./types";
import { consoleNames, officialDocs, useCases } from "./usecases";

type Use = { role: string; asset: string };
type Entry = {
  name: string;
  /** Health check id when this app can verify the service. */
  check?: string;
  /** How the status is proven when it is not the service's own check. */
  proof?: string;
  /** This app's own server: answering this page is the check. */
  servesPage?: boolean;
  mule?: Use;
  bank?: Use;
};

const catalog: Entry[] = [
  {
    name: "AWC access keys and tokens (Knox)",
    check: "lakehouse",
    proof: "Shown by the signed-in Lakehouse query",
    mule: {
      role: "Signs the app's and Flink's service calls",
      asset: "App key, separate Flink key",
    },
    bank: {
      role: "Signs Trino, Data Engineering and dashboard connections",
      asset: "Access key or token",
    },
  },
  {
    name: "Data generator (Project Axon assets)",
    bank: {
      role: "Serves dummy records for ingestion",
      asset: "End2EndLabs Project-Axon/assets",
    },
  },
  {
    name: "Web app server",
    servesPage: true,
    proof: "Served this page",
    mule: {
      role: "Publishes, consumes, queries and records decisions",
      asset: "mule-ring-demo",
    },
    bank: {
      role: "Reads tables for analyst workflows",
      asset: "axon-banking-workbench",
    },
  },
  {
    name: "AWS IAM (external)",
    bank: {
      role: "Grants bucket and Glue access",
      asset: "CDE/cde_node_role_policy.json",
    },
  },
  {
    name: "Streams Messaging",
    check: "streams",
    mule: {
      role: "Carries payment and alert events",
      asset: "axon.payments.v1, axon.mule-alerts.v1",
    },
  },
  {
    name: "Streaming Analytics",
    check: "streaming",
    mule: {
      role: "Flags fan-in and fan-out, writes to Iceberg",
      asset: "3 Flink SQL jobs",
    },
  },
  {
    name: "Harmony Catalog",
    check: "harmony",
    mule: {
      role: "Iceberg REST catalog, ownership and lineage",
      asset: "harmonycatalog.axon_fraud",
    },
  },
  {
    name: "Lakehouse Engine (Trino)",
    check: "lakehouse",
    mule: {
      role: "Case evidence and decision records",
      asset: "payment_events, mule_alerts, case_decisions",
    },
    bank: {
      role: "Queries branch data through the Hive connector",
      asset: "glue catalog",
    },
  },
  {
    name: "PuppyGraph",
    check: "graph",
    mule: {
      role: "Finds rings across linked accounts",
      asset: "graph_accounts, graph_payments",
    },
  },
  {
    name: "Agent Studio",
    check: "agent",
    mule: {
      role: "Drafts the case file",
      asset: "integrations/agent-instructions.txt",
    },
  },
  {
    name: "AI Inference",
    check: "inference",
    mule: {
      role: "Drafts the case while no agent is deployed",
      asset: "Qwen2.5-7B-Instruct",
    },
    bank: {
      role: "Serves the model behind AI Visual",
      asset: "Qwen2.5-7B-Instruct",
    },
  },
  {
    name: "AI Registry",
    bank: { role: "Registers the hosted model", asset: "CAI/model_args.txt" },
  },
  {
    name: "Cloudera DataFlow (NiFi)",
    bank: {
      role: "Ingests call-center records as Parquet",
      asset: "CDF/Project-axon-banking.json",
    },
  },
  {
    name: "Object storage (S3 or Object Store)",
    check: "lakehouse",
    proof: "Shown by the Iceberg table query",
    mule: {
      role: "Holds the Iceberg data and metadata files",
      asset: "Harmony warehouse bucket",
    },
    bank: { role: "Holds ingested and summary data", asset: "Project bucket" },
  },
  {
    name: "AWS Glue Data Catalog (external)",
    bank: { role: "External metastore", asset: "CLE/create_queries.txt" },
  },
  {
    name: "Data Explorer",
    bank: {
      role: "Creates schemas and external tables",
      asset: "CLE/glue_catalog_database_setup.sql",
    },
  },
  {
    name: "Data Engineering (Spark)",
    bank: {
      role: "Builds the daily interaction summary",
      asset: "CDE/CallCenterSummary_Ozone.py",
    },
  },
  {
    name: "Workflow Orchestrator (Airflow)",
    bank: { role: "Schedules the Spark job", asset: "CWO/Dag_job_glue.py" },
  },
  {
    name: "Data Visualization",
    bank: {
      role: "Branch Performance dashboard and AI Visual",
      asset: "CDV/AI_Visual_Trino_Glue.json",
    },
  },
  {
    name: "Unified Data Fabric (Apache Ranger)",
    mule: {
      role: "Authorizes topics, consumer groups and tables",
      asset: "axon-mule-demo-topics, axon-mule-demo-groups",
    },
    bank: { role: "Policies for Data Visualization", asset: "Setup step 8" },
  },
];

const docsFor = (name: string) =>
  useCases
    .flatMap((u) => u.docs)
    .find(([label]) => name.includes(label))?.[1] ??
  officialDocs("cloudera-anywhere-cloud");

const labels: Record<string, string> = {
  dummy: "stand-in",
  unconfigured: "not configured",
};

const meanings: [string, string, string][] = [
  [
    "verified",
    "verified",
    "An authenticated check of this service passed at the last refresh.",
  ],
  [
    "connected",
    "connected",
    "The service answers, but its part of the use case is not proven yet.",
  ],
  [
    "connected",
    "registry connected",
    "Agent Studio lists models, but no case agent has drafted a case.",
  ],
  [
    "configured",
    "configured",
    "Settings are present. Only a successful use proves them.",
  ],
  [
    "blocked",
    "blocked",
    "Set up, but the check failed. This part of the flow will not work.",
  ],
  [
    "unconfigured",
    "not configured",
    "Required settings are missing from the server's .env file.",
  ],
  [
    "dummy",
    "stand-in",
    "A labelled local substitute runs instead of the AWC engine.",
  ],
  [
    "sample",
    "sample",
    "Sample mode: illustrative data, no live service is checked.",
  ],
];

const restart = "Then restart the app and click Refresh data.";

// The step that would move this service to a working state, if there is one.
function actionFor({ id, state, detail }: Service): string {
  if (state === "sample")
    return "None for the demo. Switch to Live AWC to check the real service.";
  if (state === "verified") return "";
  switch (id) {
    case "streams":
      if (state === "connected") return "";
      return state === "blocked"
        ? "Wait a few seconds and refresh; the app reconnects by itself. If it stays blocked, check KAFKA_BROKERS, the access key, and the Ranger topic and group policies (guide sections 3 and 12)."
        : `Set KAFKA_BROKERS and authentication in .env (guide section 3). ${restart}`;
    case "streaming":
      return state === "connected"
        ? "Required for live alerts. In the AWC console create an access key named axon-mule-flink-demo, then run npm run flink:key -- store and npm run flink:jobs -- deploy. If jobs are deployed but not running, run npm run flink:jobs -- status."
        : `Check STREAMING_API_URL, the access key and Ranger access (guide section 5). ${restart}`;
    case "harmony":
      return `Check HARMONY_URL, HARMONY_WAREHOUSE and Ranger catalog access, and run npm run lakehouse:setup if the tables are missing (guide section 4). ${restart}`;
    case "lakehouse":
      return `Check TRINO_URL, Ranger table access and that the engine is running, and run npm run lakehouse:setup if the tables are missing (guide section 4). ${restart}`;
    case "graph":
      return state === "dummy"
        ? "Optional: the demo works with the stand-in. For real graph queries, deploy PuppyGraph from AWC Marketplace, set GRAPH_PROVIDER=puppygraph and its URL (guide section 6)."
        : "Select an alert and click Analyze linked accounts to prove the query path (guide section 6).";
    case "agent":
      return state === "unconfigured" || state === "blocked"
        ? `Check AGENT_STUDIO_REGISTRY_URL and your access to Agent Studio (guide section 7). ${restart}`
        : "Optional while AI Inference drafts cases. To use an Agent Studio agent, publish and deploy it with npm run agent and set AGENT_CHAT_URL (guide section 7).";
    case "inference":
      return `Check that the model endpoint is running (not scaled to zero), then AI_INFERENCE_URL, AI_INFERENCE_MODEL and access; test with npm run test:draft. ${restart}`;
    default:
      return detail;
  }
}

export function StatusLegend() {
  return (
    <details className="status-legend">
      <summary>What each status means</summary>
      <dl>
        {meanings.map(([state, label, meaning]) => (
          <div key={label}>
            <dt>
              <span className={`badge ${tone(state)}`}>{label}</span>
            </dt>
            <dd>{meaning}</dd>
          </div>
        ))}
      </dl>
    </details>
  );
}

export function ServiceAction({ service }: { service: Service }) {
  const action = actionFor(service);
  return (
    <p className="service-action">
      {action ? (
        <>
          <strong>Your action:</strong> {action}
        </>
      ) : (
        "No action needed."
      )}
    </p>
  );
}

const tone = (state: string) =>
  ["verified", "connected"].includes(state)
    ? "green"
    : ["dummy", "blocked"].includes(state)
      ? "amber"
      : "";

export function ServiceBadge({ service }: { service?: Service }) {
  if (!service) return <span className="badge">not checked by this app</span>;
  return (
    <span className={`badge ${tone(service.state)}`}>
      {service.id === "agent" && service.state === "connected"
        ? "registry connected"
        : (labels[service.state] ?? service.state)}
    </span>
  );
}

function UseCell({ label, use }: { label: string; use?: Use }) {
  if (!use)
    return (
      <td className="catalog-unused" data-label={label}>
        Not used
      </td>
    );
  return (
    <td data-label={label}>
      {use.role}
      <code>{use.asset}</code>
    </td>
  );
}

function ExternalLink({ href, children }: { href: string; children: string }) {
  return (
    <a href={href} target="_blank" rel="noreferrer">
      {children}
    </a>
  );
}

function LinkList({
  title,
  links,
  empty,
}: {
  title: string;
  links: [string, string][];
  empty?: string;
}) {
  return (
    <div>
      <h3>{title}</h3>
      {links.length ? (
        <ul>
          {links.map(([label, url]) => (
            <li key={label}>
              <ExternalLink href={url}>{label}</ExternalLink>
            </li>
          ))}
        </ul>
      ) : (
        <p>{empty}</p>
      )}
    </div>
  );
}

export function AwcUseCases({ links }: { links: Record<string, string> }) {
  const [selected, setSelected] = useState("mule");
  const useCase = useCases.find((u) => u.id === selected) ?? useCases[0];
  return (
    <section className="panel catalog-panel usecase-panel">
      <div className="section-heading">
        <div>
          <h2>Architecture, setup and links</h2>
          <p>{useCase.summary}</p>
        </div>
        <div className="usecase-switch" role="group" aria-label="Use case">
          {useCases.map((u) => (
            <button
              key={u.id}
              className="secondary-button"
              aria-pressed={u.id === useCase.id}
              onClick={() => setSelected(u.id)}
            >
              {u.name}
            </button>
          ))}
        </div>
      </div>
      <h3 className="usecase-heading">Architecture and data pipeline</h3>
      <ol className="usecase-flow">
        {useCase.pipeline.map(([stage, service, action, asset]) => (
          <li key={stage}>
            <b>{stage}</b>
            <strong>{service}</strong>
            <span>{action}</span>
            <code>{asset}</code>
          </li>
        ))}
      </ol>
      <h3 className="usecase-heading">Where the figures come from</h3>
      <dl className="usecase-figures">
        {useCase.figures.map(([figure, source]) => (
          <div key={figure}>
            <dt>{figure}</dt>
            <dd>{source}</dd>
          </div>
        ))}
      </dl>
      <h3 className="usecase-heading">Set up and run</h3>
      <ol className="usecase-steps">
        {useCase.steps.map((step) => (
          <li key={step.title}>
            <strong>{step.title}</strong>
            <p>
              {step.detail}{" "}
              {step.url && <ExternalLink href={step.url}>Guide</ExternalLink>}
            </p>
            {step.command && <code>{step.command}</code>}
          </li>
        ))}
      </ol>
      {useCase.addOns && (
        <>
          <h3 className="usecase-heading">Optional add-ons</h3>
          <dl className="usecase-figures">
            {useCase.addOns.map((addOn) => (
              <div key={addOn.name}>
                <dt>{addOn.name}</dt>
                <dd>
                  <b>To connect:</b> {addOn.needs}
                </dd>
                <dd>
                  <b>What changes:</b> {addOn.changes}
                </dd>
                <dd>
                  <b>In the demo:</b> {addOn.demo}
                </dd>
              </div>
            ))}
            {useCase.addOnGuide && (
              <ExternalLink href={useCase.addOnGuide}>
                Full steps, contract and limits
              </ExternalLink>
            )}
          </dl>
        </>
      )}
      <div className="usecase-links">
        <LinkList
          title="AWC consoles"
          links={useCase.consoles
            .filter((key) => links[key])
            .map((key) => [consoleNames[key], links[key]])}
          empty="No console links yet. Set the service URLs in .env."
        />
        <LinkList title="Our guides" links={useCase.guides} />
        <LinkList title="Official docs" links={useCase.docs} />
      </div>
    </section>
  );
}

export function AwcCatalog({ services }: { services: Service[] }) {
  return (
    <section className="panel catalog-panel">
      <div className="section-heading">
        <div>
          <h2>Every AWC service in Project Axon</h2>
          <p>
            Status comes from this app's own checks. It does not check services
            that only the bank analytics blueprint uses.
          </p>
        </div>
      </div>
      <div className="catalog-scroll">
        <table className="catalog-table">
          <thead>
            <tr>
              <th scope="col">Service</th>
              <th scope="col">Mule-ring detection</th>
              <th scope="col">Bank branch analytics</th>
              <th scope="col">Status here</th>
            </tr>
          </thead>
          <tbody>
            {catalog.map((entry) => (
              <tr key={entry.name}>
                <th scope="row">
                  <ExternalLink href={docsFor(entry.name)}>
                    {entry.name}
                  </ExternalLink>
                </th>
                <UseCell label="Mule-ring detection" use={entry.mule} />
                <UseCell label="Bank branch analytics" use={entry.bank} />
                <td data-label="Status here">
                  {entry.servesPage ? (
                    <span className="badge green">connected</span>
                  ) : entry.mule ? (
                    <ServiceBadge
                      service={services.find((s) => s.id === entry.check)}
                    />
                  ) : (
                    <span className="badge">not used here</span>
                  )}
                  {entry.proof && <code>{entry.proof}</code>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
