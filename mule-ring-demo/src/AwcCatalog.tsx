import { useState } from "react";
import type { Service } from "./types";
import { consoleNames, officialDocs, useCases } from "./usecases";

type Use = { role: string; asset: string };
type Entry = {
  name: string;
  /** Health check id when this app can verify the service. */
  check?: string;
  mule?: Use;
  bank?: Use;
};

const catalog: Entry[] = [
  {
    name: "AWC access keys and tokens (Knox)",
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
    name: "Apache Ranger",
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

export function ServiceBadge({ service }: { service?: Service }) {
  if (!service) return <span className="badge">not checked by this app</span>;
  const tone = ["verified", "connected"].includes(service.state)
    ? "green"
    : ["dummy", "blocked"].includes(service.state)
      ? "amber"
      : "";
  return (
    <span className={`badge ${tone}`}>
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
                  <ServiceBadge
                    service={services.find((s) => s.id === entry.check)}
                  />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
