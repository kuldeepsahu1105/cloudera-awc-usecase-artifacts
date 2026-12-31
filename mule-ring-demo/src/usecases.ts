const repo =
  "https://github.com/kuldeepsahu1105/cloudera-awc-usecase-artifacts";
const mule = `${repo}/blob/kuldeepsahu1105-mule-ring-detection-demo/mule-ring-demo`;
const bank = `${repo}/blob/main/README.md`;
const workbench = `${repo}/blob/axon-banking-workbench/axon-banking-workbench`;

export const officialDocs = (product: string) =>
  `https://docs.cloudera.com/${product}/2.0/index.html`;

type Link = [label: string, url: string];
type Step = { title: string; detail: string; command?: string; url?: string };
export type UseCase = {
  id: "mule" | "bank";
  name: string;
  summary: string;
  pipeline: [stage: string, service: string, action: string, asset: string][];
  figures: [figure: string, source: string][];
  steps: Step[];
  addOns?: { name: string; needs: string; changes: string; demo: string }[];
  addOnGuide?: string;
  consoles: string[];
  guides: Link[];
  docs: Link[];
};

const guide = (anchor: string) => `${mule}/docs/AWC_SETUP.md#${anchor}`;
const bankStep = (anchor: string) => `${bank}#${anchor}`;

export const useCases: UseCase[] = [
  {
    id: "mule",
    name: "Mule-ring detection",
    summary:
      "Payments stream in, patterns are flagged, linked accounts are graphed and a case is drafted for an investigator. This web app runs the flow.",
    pipeline: [
      [
        "Identity",
        "AWC access keys (Knox)",
        "Server exchanges a key for a token",
        ".env, never in the browser",
      ],
      [
        "Generate",
        "This web app",
        "Creates synthetic payments with both accounts",
        "server/sample.js, payment schema",
      ],
      [
        "Ingest",
        "Streams Messaging",
        "Producer writes events",
        "axon.payments.v1",
      ],
      [
        "Detect",
        "Streaming Analytics",
        "Flags fan-in and fan-out in 1-minute windows",
        "flink-detection.sql → axon.mule-alerts.v1",
      ],
      [
        "Persist",
        "Streaming Analytics",
        "Writes payments and alerts to tables",
        "flink-lakehouse.sql, flink-alerts-lakehouse.sql",
      ],
      [
        "Catalog and store",
        "Harmony Catalog, Iceberg, object storage",
        "Holds tables, snapshots and lineage",
        "harmonycatalog.axon_fraud",
      ],
      [
        "Govern",
        "Unified Data Fabric (Apache Ranger)",
        "Allows topics, groups and tables",
        "Check policies before the demo",
      ],
      [
        "Retrieve",
        "Lakehouse Engine (Trino)",
        "Reads evidence pinned to one snapshot",
        "payment_events",
      ],
      [
        "Link",
        "PuppyGraph",
        "Traces rings across accounts",
        "graph_accounts, graph_payments",
      ],
      [
        "Draft",
        "Agent Studio or AI Inference",
        "Drafts the case file",
        "agent-instructions.txt",
      ],
      [
        "Approve",
        "Investigator",
        "Approves with a note",
        "case_decisions table",
      ],
    ],
    figures: [
      [
        "Payments and alerts on screen",
        "Events this app consumed from the two topics, kept in a local file (latest 5,000 each). Not a count of the Iceberg tables.",
      ],
      [
        "Alert evidence and graph",
        "Trino query of payment_events at a pinned snapshot, then the graph engine shown with the result.",
      ],
      [
        "Cases and approvals",
        "Local file. Approvals are also written to case_decisions, and the case shows if that failed.",
      ],
      [
        "Service status",
        "Live checks made by this app's server, with the last check time.",
      ],
      [
        "Sample demo",
        "Illustrative data generated locally. It never checks or writes live services.",
      ],
    ],
    steps: [
      {
        title: "Configure the app",
        detail:
          "Create an AWC access key, then fill .env with your endpoints. Credentials stay on the server.",
        command: "cd mule-ring-demo && npm install && cp .env.example .env",
        url: guide("2-configure-all-inputs-through-environment--secrets"),
      },
      {
        title: "Create topics and Ranger policies",
        detail:
          "Two Kafka topics, plus topic and consumer-group policies. Check them even if they exist.",
        url: guide(
          "3-cloudera-streams-messaging-csm-setup-topics-and-producer",
        ),
      },
      {
        title: "Create the Iceberg tables",
        detail: "Creates the three tables in Harmony through Trino.",
        command: "npm run lakehouse:setup",
        url: guide("4-harmony-catalog-storage-and-lakehouse-engine"),
      },
      {
        title: "Deploy the streaming jobs",
        detail:
          "Needs a separate access key made in the AWC console for Flink.",
        command: "npm run flink:key -- store && npm run flink:jobs -- deploy",
        url: guide("5-cloudera-streaming-analytics-csa-setup-and-sql-jobs"),
      },
      {
        title: "Set up case drafting",
        detail:
          "Deploy the Agent Studio agent, or set AI Inference and test it.",
        command: "npm run test:draft",
        url: guide("7-deploy-the-agent-studio-case-agent"),
      },
      {
        title: "Choose the graph engine",
        detail:
          "The labelled stand-in works today. Switch to PuppyGraph once it is deployed.",
        url: guide("6-puppygraph-is-core-dummy-now-marketplace-engine-later"),
      },
      {
        title: "Build, run and verify",
        detail: "Open http://127.0.0.1:4310 and follow the demo checks.",
        command: "npm run build && npm start",
        url: guide("8-build-and-run-the-web-app"),
      },
    ],
    addOnGuide: guide(
      "14-optional-add-ons-puppygraph-and-the-agent-studio-case-agent",
    ),
    addOns: [
      {
        name: "PuppyGraph",
        needs:
          "Deploy it from AWC Marketplace, map graph_accounts and graph_payments, then set GRAPH_PROVIDER=puppygraph, its wss:// Gremlin URL, username and password.",
        changes:
          "Graph results read puppygraph instead of dummy and the badge reads configured. Engine errors stop drafting; nothing falls back.",
        demo: "Analyze a selected alert and show the query in PuppyGraph's log. Without it, show the labelled stand-in.",
      },
      {
        name: "Agent Studio case agent",
        needs:
          "A working model and deployed agent, plus an HTTPS bridge you build. Set AGENT_DRAFT_URL and check it with npm run test:draft.",
        changes:
          "Drafts come from the agent instead of AI Inference and are labelled so. If it fails, no case is created.",
        demo: "Draft a case, show the drafter and invocation ID, then approve. Without it, AI Inference drafts.",
      },
    ],
    consoles: [
      "console",
      "streaming",
      "lakehouse",
      "harmony",
      "agent",
      "graph",
      "ranger",
    ],
    guides: [
      ["Setup and integration guide", `${mule}/docs/AWC_SETUP.md`],
      ["Web app README", `${mule}/README.md`],
      ["Scripts, queries and commands", `${mule}/integrations/README.md`],
    ],
    docs: [
      ["Cloudera Anywhere Cloud", officialDocs("cloudera-anywhere-cloud")],
      ["Streams Messaging", officialDocs("cloudera-streams-messaging")],
      ["Streaming Analytics", officialDocs("cloudera-streaming-analytics")],
      ["Harmony Catalog", officialDocs("cloudera-harmony-catalog")],
      ["Lakehouse Engine", officialDocs("cloudera-lakehouse-engine")],
      ["Agent Studio", officialDocs("cloudera-agent-studio")],
      ["Cloudera AI", officialDocs("cloudera-ai")],
      ["PuppyGraph", "https://docs.puppygraph.com/"],
      ["Apache Iceberg", "https://iceberg.apache.org/docs/latest/"],
      ["Apache Ranger", "https://ranger.apache.org/"],
    ],
  },
  {
    id: "bank",
    name: "Bank branch analytics",
    summary:
      "The original Project Axon pipeline turns branch and call-center data into tables, summaries and dashboards. The Banking Analytics web app reads them.",
    pipeline: [
      [
        "Identity",
        "AWC access keys (Knox), AWS IAM",
        "Authorizes services, storage and Glue",
        "Keys and roles, never in the repo",
      ],
      [
        "Generate",
        "Data generator (Project Axon assets)",
        "Serves dummy bank and call-center records",
        "HTTP API on a Linux server",
      ],
      [
        "Ingest",
        "Cloudera DataFlow (NiFi)",
        "Pulls records and writes Parquet",
        "CDF/Project-axon-banking.json",
      ],
      [
        "Store",
        "S3 or Object Store",
        "Holds one copy of the data",
        "Project bucket",
      ],
      [
        "Catalog",
        "AWS Glue Data Catalog",
        "Holds databases and table definitions",
        "External metastore",
      ],
      [
        "Define",
        "Data Explorer",
        "Creates schemas and external tables",
        "CLE/glue_catalog_database_setup.sql",
      ],
      [
        "Transform",
        "Data Engineering (Spark)",
        "Builds the daily interaction summary",
        "callcenter_interaction_summary",
      ],
      [
        "Schedule",
        "Workflow Orchestrator (Airflow)",
        "Triggers the Spark job",
        "CWO/Dag_job_glue.py",
      ],
      [
        "Govern",
        "Unified Data Fabric (Apache Ranger)",
        "Controls Data Visualization and table access",
        "Check policies before the demo",
      ],
      [
        "Retrieve",
        "Lakehouse Engine (Trino)",
        "Serves SQL through the Hive connector",
        "glue catalog",
      ],
      [
        "Visualize",
        "Data Visualization",
        "Branch Performance dashboard and AI Visual",
        "CDV/ JSON imports",
      ],
      [
        "Model",
        "AI Registry and AI Inference",
        "Registers and serves the model",
        "Qwen2.5-7B-Instruct",
      ],
      [
        "Explore",
        "Banking Analytics web app",
        "Read-only workflows over the same tables",
        "axon-banking-workbench",
      ],
    ],
    figures: [
      [
        "Web app tables and charts",
        "Live Trino queries of the glue tables. Charts count all matching rows before paging.",
      ],
      [
        "Recently viewed menus",
        "Successful results are reused for up to 60 seconds and show their fetch time.",
      ],
      [
        "CDV dashboards",
        "Data Visualization queries the same tables through its own Trino connection.",
      ],
      ["Sample demo", "Illustrative records, not the dashboard's data."],
    ],
    steps: [
      {
        title: "Deploy the data generator",
        detail: "Serves the dummy bank and call-center records.",
        url: bankStep("step-1-deploy-the-dummy-data-generator"),
      },
      {
        title: "Ingest with DataFlow",
        detail: "Upload the flow from CDF/ and write to S3 or Object Store.",
        url: bankStep("step-2-ingest-with-cloudera-dataflow-into-s3"),
      },
      {
        title: "Prepare Glue and connect Trino",
        detail: "Create the Glue access, then add the glue catalog.",
        url: bankStep("step-3-prepare-aws-glue"),
      },
      {
        title: "Create databases and tables",
        detail: "Run the SQL in CLE/ from Data Explorer.",
        url: bankStep(
          "step-5-create-databases-and-external-tables-in-cloudera-data-explorer",
        ),
      },
      {
        title: "Build and schedule summaries",
        detail: "Spark job in CDE/, scheduled by the DAG in CWO/.",
        url: bankStep(
          "step-6-create-the-spark-summary-job-in-cloudera-data-engineering",
        ),
      },
      {
        title: "Set Ranger policies and dashboards",
        detail: "Apply the policies, connect Data Visualization, import CDV/.",
        url: bankStep(
          "step-8-configure-apache-ranger-policies-for-data-visualization",
        ),
      },
      {
        title: "Deploy the AI model",
        detail: "Register and host Qwen2.5-7B-Instruct for AI Visual.",
        url: bankStep("step-11-deploy-the-ai-model-and-enable-ai-visual"),
      },
      {
        title: "Run the Banking Analytics web app",
        detail:
          "On the axon-banking-workbench branch. Open http://127.0.0.1:8080.",
        command:
          "cd axon-banking-workbench && pip install -r requirements.txt && cp .env.example .env && python app.py",
        url: `${workbench}/README.md`,
      },
    ],
    consoles: ["console", "lakehouse", "dataviz", "ranger"],
    guides: [
      ["Pipeline setup guide", bank],
      [
        "Searchable user guide",
        "https://kuldeepsahu1105.github.io/cloudera-awc-usecase-artifacts/user-guide.html",
      ],
      ["Web app README", `${workbench}/README.md`],
      [
        "Web app setup and extending",
        `${workbench}/docs/SETUP_AND_EXTENDING.md`,
      ],
      [
        "Original End2EndLabs blueprint",
        "https://github.com/cloudera/End2EndLabs/tree/main/Project-Axon/AWC",
      ],
    ],
    docs: [
      ["Cloudera Anywhere Cloud", officialDocs("cloudera-anywhere-cloud")],
      ["Data Flow", officialDocs("cloudera-data-flow")],
      ["Object Store", officialDocs("cloudera-object-store")],
      [
        "AWS Glue",
        "https://docs.aws.amazon.com/glue/latest/dg/what-is-glue.html",
      ],
      ["Data Explorer", officialDocs("cloudera-data-explorer")],
      ["Lakehouse Engine", officialDocs("cloudera-lakehouse-engine")],
      ["Data Engineering", officialDocs("cloudera-data-engineering")],
      ["Workflow Orchestrator", officialDocs("cloudera-workflow-orchestrator")],
      ["Data Visualization", officialDocs("cloudera-data-visualization")],
      ["Cloudera AI", officialDocs("cloudera-ai")],
    ],
  },
];

export const consoleNames: Record<string, string> = {
  console: "AWC console",
  streaming: "Streaming Analytics",
  lakehouse: "Trino UI",
  harmony: "Harmony Catalog API",
  agent: "Agent Studio",
  graph: "PuppyGraph",
  ranger: "Ranger (Unified Data Fabric)",
  dataviz: "Data Visualization",
};
