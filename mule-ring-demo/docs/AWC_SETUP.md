# Set up, integrate and run Project Axon mule-ring intelligence on AWC

## What this guide deploys

Use case 02 extends Project Axon's existing bank analytics platform without
overwriting its Glue tables or workflows. It adds a directed payment contract:
every event has **both source and destination account IDs**. The original
single-account CBS transactions cannot establish account-to-account edges.

```mermaid
flowchart LR
  WEB[Web app: synthetic event staging] --> K[Streams Messaging: payments topic]
  K --> F[Streaming Analytics: fan-in / fan-out]
  F --> A[Kafka: alerts topic]
  K --> I[Streaming Analytics: Iceberg sink]
  I --> H[Harmony Catalog + governed object storage]
  H --> L[Lakehouse Engine: Trino]
  A --> API[App backend]
  L --> API
  H --> API
  API --> P[PuppyGraph: core bounded-cycle and neighbor queries]
  P --> API
  API --> AG[Agent Studio: evidence-grounded case draft]
  AG --> R[Investigator reviews and approves]
```

PuppyGraph is on the critical case-drafting path. Its local stand-in is explicitly
authorized while the Marketplace engine is absent; the same graph-result
contract enters each draft. Flink detects candidate patterns, **not rings**.
PuppyGraph supplies structural ring evidence. Neither establishes criminal intent.

## Current evidence and blockers

Observations on December 30, 2026 are a snapshot, not continuing availability:

| Component | Evidence | Still required |
|---|---|---|
| AWC console / Streaming SQL Console | HTTP 302 to Knox sign-in from this session | Sign-in and authorized service access |
| Lakehouse Engine | Existing Axon Trino endpoint and `glue` catalog verified by coordinating session | Current engine readiness, service credentials, a new Harmony-backed `axon` catalog |
| Streams Messaging | Deployed experience observed by coordinating session | External broker listener, TLS CA, SASL credentials, topics and ACLs |
| Streaming Analytics | Deployed experience observed; console endpoint known | Compatible connectors, submitted jobs and successful checkpoints |
| Harmony Catalog | Management and Iceberg REST API contracts inspected in API docs | Authorized catalog, namespace/table, storage grants and successful data-plane calls |
| Agent Studio | Coordinating session observed **0 deployed agents** | Deploy a case agent and verify its invocation response mapping |
| PuppyGraph | User identifies AWC Marketplace option; not installed here | Marketplace deployment and graph mapping; dummy is selected until then |

Earlier reports of a Trino upgrade and Object Store errors have **not** been
independently cleared. Check them before creating storage or querying tables.
The web app is runnable locally; **a live end-to-end AWC run is not verified**.
No remaining service is silently emulated.

### Live (default) and explicit Sample demo mode

The app starts in **Live AWC** mode (`DATA_MODE=live`). Missing live services
remain blocked. It never switches to sample data because a service request fails.
For an offline demonstration, select **Sample demo** in the data-mode switch.
This explicitly selected mode uses 24 seeded local payments, a local fan-in/out
reference detector, illustrative metadata, dummy graph analysis and a
deterministic **sample case template**, not an AI/Agent Studio response.
No sample action calls the live-service adapters.

The live cache/cases and sample cache/cases use separate persistent stores
(`DATA_DIR/workbench.json` and `DATA_DIR/sample/workbench.json`). Approval in one
mode cannot find or update a case in the other. The sample banner, metrics,
service statuses, case narrative and exports retain their provenance.
Existing configured live consumers may continue in the background, but never
write to the sample store.

Set `ALLOW_SAMPLE_MODE=false` to disable the sample workflow on a deployment.
Set `DATA_MODE=sample` only when intentionally starting in demo mode.
Table operations and filtered CSV export affect the view only. Case JSON export
contains the selected case, provenance and evidence snapshot.

## 1. Plan the AWC project, blueprints and identities

Use the AWC console's deployed experiences/Marketplace workflow with your
organization's approved blueprint versions. This repository does **not** contain
an exported AWC blueprint and must not be presented as a native import manifest.
Actual blueprint names and sizing vary with the installed AWC release.

| Engine / blueprint responsibility | Required configuration / validation |
|---|---|
| Streams Messaging | Kafka brokers with reachable TLS/SASL listener; topics below; service identities and consumer-group permissions |
| Streaming Analytics | SQL editor/Flink engine; matching Kafka JSON, Iceberg runtime and S3 IO dependencies; checkpoint/savepoint storage; 10-second checkpoints |
| Harmony Catalog | INTERNAL catalog/warehouse `axon`, governed storage location, namespace `axon_fraud`, Ranger grants |
| Lakehouse Engine | Healthy Trino engine; **new** Iceberg REST catalog `axon` backed by Harmony; object-store access |
| PuppyGraph Marketplace | Network access to the same governed tables, graph schema mapping, WSS Gremlin endpoint; install later if not licensed/deployed |
| Agent Studio | Agent runtime, actual model deployment/credentials and an authenticated invocation endpoint; no deployed case agent currently exists |
| Web application | Node 24+ or Docker, secret injection, persistent volume, loopback or authenticated TLS ingress |

Do not resize, upgrade, delete or redeploy shared engines just to run this demo.
Have the platform owner confirm compatible versions, capacity and any deployment
cost before provisioning. Record engine IDs, blueprint versions, network routes,
storage grants and job IDs in your deployment change record.

Use least-privilege workload identities. Separate the Flink writer, app reader
and investigator where supported. The demo default `TRINO_USER=admin` mirrors
the observed Axon setup, not a production privilege recommendation.

Allow only these flows: app→Kafka/Trino/Harmony/agent/PuppyGraph, Flink→Kafka/
Harmony/object store, PuppyGraph→governed data source. Use TLS and trusted CAs;
never disable certificate verification. Register any internal CA with
`NODE_EXTRA_CA_CERTS` for HTTPS and `KAFKA_CA_FILE` for Kafka.

## 2. Configure all inputs through environment / secrets

From the repository root:

```bash
cd mule-ring-demo
cp .env.example .env
chmod 600 .env
```

Edit `.env` locally, or inject the same names using a secret manager, Kubernetes
Secret/ConfigMap or your approved AWC application deployment mechanism.
No startup prompts are required. `.env`, generated SQL and local state are ignored
by Git and excluded from the Docker build.

| Variables | Purpose |
|---|---|
| `HOST`, `PORT`, `DATA_DIR`, `REVIEWER_NAME` | Bind address, port, persistent state and demo reviewer identity |
| `DATA_MODE`, `ALLOW_SAMPLE_MODE` | Default `live`; explicitly enable/disable isolated local sample walkthrough |
| `APP_API_TOKEN` | Required for non-loopback binds; browser-session API access, **not** an AWC credential |
| `AWC_AUTH_MODE` | `access-key` by default; `jwt` only when explicitly selected |
| `AWC_TOKEN_URL`, `AWC_CLIENT_ID`, `AWC_CLIENT_SECRET` | Server-side client-credential exchange |
| `AWC_JWT` | Explicit JWT alternative, never an automatic fallback |
| `KAFKA_BROKERS`, `KAFKA_SSL`, `KAFKA_CA_FILE` | Comma-separated bootstrap hosts/ports; TLS required |
| `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Node Kafka auth: `scram-sha-512`, `scram-sha-256` or `plain` |
| `KAFKA_PAYMENTS_TOPIC`, `KAFKA_ALERTS_TOPIC`, `KAFKA_GROUP_ID` | Topics and stable app consumer group |
| `KAFKA_FLINK_SASL_MECHANISM`, `KAFKA_JAAS_CONFIG` | Flink connector auth; uppercase mechanism, complete JAAS string |
| `TRINO_URL`, `TRINO_USER`, `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_PAYMENTS_TABLE` | Query endpoint and evidence relation |
| `HARMONY_URL`, `HARMONY_WAREHOUSE`, `DEMO_DATA_OWNER` | Native Iceberg REST metadata and SQL governance ownership |
| `STREAMING_STATUS_URL`, `STREAMING_TOKEN` | Authenticated status URL for the **detection job**; optional distinct bearer token |
| `GRAPH_PROVIDER` | Explicit `dummy` or `puppygraph`; never changes automatically on failure |
| `PUPPYGRAPH_GREMLIN_URL`, `PUPPYGRAPH_USERNAME`, `PUPPYGRAPH_PASSWORD` | Native Gremlin WSS client credentials |
| `PUPPYGRAPH_ADAPTER_URL`, `PUPPYGRAPH_TOKEN` | Optional gateway alternative to native Gremlin |
| `AGENT_DRAFT_URL`, `AGENT_TOKEN` | Deployment-specific case-agent adapter; optional distinct bearer token |

Set all nonsecret endpoint values from your environment. Observed coedemoga values:

| Purpose | Observed URL |
|---|---|
| Console | `https://console.awc.coedemoga.clouderapartners.click` |
| Token exchange | `https://console.awc.coedemoga.clouderapartners.click/api/v1/auth/access-keys/token` |
| Trino | `https://c007-coedemoga-cl-e6b59e.coedemoga-cle-cluster.coedemoga.clouderapartners.click` |
| Streaming SQL Console | `https://coedemoga-csa-csa-ssb-sse.coedemoga-csa-cluster.coedemoga.clouderapartners.click/` |
| Harmony REST | `https://coedemoga-cle-harmony-catalog-api.coedemoga-cle-cluster.coedemoga.clouderapartners.click/api/catalog` |
| Harmony API docs | `https://coedemoga-cle-harmony-catalog-api.coedemoga-cle-cluster.coedemoga.clouderapartners.click/docs` |
| Agent Studio | `https://studio.coedemoga-cas-cluster.coedemoga.clouderapartners.click/` |

These are not public unauthenticated APIs. Replace with your own environment
values. Do not paste credentials, JWTs, cookies or secret-bearing screenshots in
chat, issues or commits.

### Default: AWC access-key exchange and automatic renewal

Create a least-privilege access key in **My Profile → Access keys** or through
AWC Auth API Explorer. Store the returned ID/secret in the secret store.
The API Explorer documents:

```http
POST /api/v1/auth/access-keys/token
Content-Type: application/x-www-form-urlencoded
Authorization: Basic <base64(client_id:client_secret)>

grant_type=client_credentials
```

Expected JSON: `access_token`, `token_type: "Bearer"`, `expires_in: 3600`.
The backend caches this **in memory only**, refreshes 60 seconds before expiry,
and coalesces concurrent exchanges. It supplies bearer auth to Trino, Harmony
and (unless overridden) the configured AWC job/agent endpoints. Expired credentials,
400/401/403/503, SSO redirects and non-JSON responses surface as errors. It does
not retry side-effecting calls or silently switch auth modes.

For the explicit alternative, set `AWC_AUTH_MODE=jwt` and inject `AWC_JWT`.
The app cannot renew a manually supplied JWT; replace it and restart when it
expires. Prefer access-key exchange for unattended use.
Kafka SASL and PuppyGraph SASL are separate protocols, not AWC bearer auth.

## 3. Cloudera Streams Messaging (CSM): setup, topics and producer

CSM is the Kafka transport, not the Streaming Analytics SQL engine:

1. In AWC **Deployed experiences**, select the existing Streams Messaging
   deployment. If absent, ask the platform owner to provision the Streams
   Messaging experience/blueprint for this environment and wait for readiness.
2. Open its service UI (the observed environment routes through
   `/data-apps/surveyor-plugin/coedemoga-csm-surveyor`). Confirm brokers are
   healthy before creating topics.
3. Obtain the external/bootstrap listener advertised to the **app's network**.
   Have the administrator provide TLS trust and a service principal's SASL
   mechanism and credential through the secret manager. A console login is not
   automatically a Kafka credential.
4. Create topics and grant the service/topic/group permissions below using the
   Kafka admin tooling or the installed UI's supported topic/security controls.
5. From the same network as the app, list topics with the secure client config,
   produce/consume one explicitly synthetic event, then configure the app's
   matching `.env` fields. Confirm consumed records, not just an open socket.

In Streams Messaging, obtain the reachable **broker bootstrap listener**, not the
Surveyor/console URL. Configure TLS CA and the actual SASL mechanism in `.env`.
Use an approved Kafka admin client to create:

```bash
kafka-topics.sh --bootstrap-server <brokers> --command-config <secure-client.properties> \
  --create --topic axon.payments.v1 --partitions 3 --replication-factor <supported-factor>
kafka-topics.sh --bootstrap-server <brokers> --command-config <secure-client.properties> \
  --create --topic axon.mule-alerts.v1 --partitions 3 --replication-factor <supported-factor>
```

Use replication supported by the deployed cluster (typically 3 only if at least
3 brokers exist). The app does not auto-create topics. Grant the app Write on
payments, Read on payments/alerts and Read on its consumer group; detection
reads payments and writes alerts; the Iceberg sink independently reads payments.

The web app generates 24 synthetic payments per batch. A ring-shaped subset is
`A100 → B200..B205 → C300 → A100`, plus unrelated pairs, all prefixed `SYN-`.
Amounts and identifiers are not customer data. Fields:

```json
{
  "event_id": "SYN-example-001",
  "event_time": "2026-12-30T12:00:00.000Z",
  "source_account_id": "SYN-A100",
  "destination_account_id": "SYN-B200",
  "amount": 4200,
  "currency": "USD",
  "channel": "mobile",
  "synthetic": true
}
```

Only USD and `synthetic=true` are accepted in this demo. JSON is strict; unexpected
fields, malformed messages or invalid contracts block the consumer visibly.
Publishing always sends the **whole staged batch**, never only selected/filtered
rows. Acknowledgment by Kafka is not proof of Flink processing or table ingestion.

## 4. Harmony Catalog, storage and Lakehouse Engine

Existing Axon uses a Trino `glue` Hive catalog. **Glue is not automatically
Harmony Catalog.** Keep it unchanged. Provision an INTERNAL Harmony catalog/
warehouse named `axon` with the platform owner, a healthy allowed S3 or COS bucket,
and Ranger policies for catalog/namespace/table metadata and `table-data-read`
or `table-data-write` as appropriate. Catalog creation is the separate
management API (`/api/management/v1`); use the documented UI/API request body,
not an invented import command.

The app uses the documented Iceberg REST API:

1. `GET ${HARMONY_URL}/v1/config?warehouse=axon` to obtain `prefix` from overrides/defaults.
2. `GET ${HARMONY_URL}/v1/{prefix}/namespaces/axon_fraud/tables/payment_events`.
3. Validate real Iceberg table metadata and required ownership/lineage properties.

Ranger denials are HTTP 403. A metadata property is **not** an access policy.
The app does not create policies or alter metadata.

In Lakehouse Engine add a new `axon.properties` using
[`integrations/trino-axon.properties.example`](../integrations/trino-axon.properties.example).
Its REST OAuth2 and vended-credential options are version-dependent: confirm
support in your engine before applying. Secret-inject access credentials.
For COS use its working HTTPS endpoint and path-style access if required.
If the engine cannot use this REST catalog, **stop and record the blocker**;
do not relabel an unrelated Glue table as Harmony-integrated.

Run the rendered `lakehouse.sql` in Trino to create the namespace, Iceberg payment
table and deduplicated graph views. `CREATE OR REPLACE VIEW` updates only this
use-case's `graph_*` views. It does not modify existing Axon analytics.

## 5. Cloudera Streaming Analytics (CSA): setup and SQL jobs

CSA hosts the Flink computations; it consumes CSM topics:

1. Open AWC **Deployed experiences → Streaming Analytics**. Reuse a healthy
   engine if available. If absent, have the platform owner deploy its approved
   CSA blueprint/experience and checkpoint storage; do not modify shared engine
   infrastructure from this app.
2. Open the **Streaming SQL Console** using the deployed engine's endpoint,
   sign in, and select its supported Flink execution environment.
3. In the console's connector/catalog configuration, register the Kafka JSON
   connector, the **version-matched** Iceberg Flink runtime and S3 IO support.
   Verify their presence in the runtime; do not assume submitting SQL installs
   missing JARs. Use the engine's secret references/credential facility if present.
4. Configure the CSM TLS truststore and SASL identity on every task manager, not
   just your laptop. Ensure Flink can reach advertised broker addresses.
5. Follow the catalog/table and two-job submission sequence below. Record job
   IDs from the deployed console. Verify RUNNING state **and** successful
   checkpoints/input/output metrics in the Flink job UI.

The SQL uses upstream SQL Client aliases `default_catalog.default_database` for
the temporary Kafka source. If CSA supplies different aliases, use the actual
catalog/database shown by its SQL console. This is a deployment compatibility
adjustment, not a reason to run against an unrelated catalog.

The templates are upstream Flink/Iceberg integration artifacts, **not live-verified
AWC exports**. Check exact connector versions and allowed properties against the
deployed engine. Install only matching approved connector/runtime packages.

Set the SQL-render inputs in `.env`. For SCRAM, for example:

```dotenv
KAFKA_FLINK_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_JAAS_CONFIG='org.apache.kafka.common.security.scram.ScramLoginModule required username="<service-user>" password="<service-password>";'
```

Then:

```bash
npm ci
npm run render:awc
```

Rendered SQL is written to ignored `generated/` with owner-only permissions and
contains credentials. Never commit it, upload it to public storage, or log it.
If using an engine secret-provider facility, substitute secret references instead
of embedding credentials in SQL and restrict job-config access.

1. Register the Harmony REST Iceberg catalog using the `CREATE CATALOG` statement
   in `flink-lakehouse.sql`. This uses Iceberg OAuth client credentials and
   vended S3 credentials; verify compatibility and renewal beyond one hour.
   The deployed Flink catalog alias is `axon`, independent of the Trino alias.
2. Submit `generated/lakehouse.sql` in Trino, after step 4's catalog is ready.
3. Run `generated/governance.sql` in the Flink session with that Iceberg catalog.
   It records owner, synthetic classification and the declared ingestion lineage.
   These are deployment-supplied metadata, not auto-discovered lineage.
4. Submit **two separate long-running SQL jobs**:
   `flink-detection.sql` and `flink-lakehouse.sql`. Use separate consumer groups.
5. Confirm both jobs are RUNNING, checkpoints complete and records reach the table.
   Set `STREAMING_STATUS_URL` to the actual Flink REST
   `/jobs/<detection-job-id>` endpoint returning `{"state":"RUNNING",...}`.
   The Streaming SQL Console UI URL itself does not satisfy this contract.

Detection rules aggregate **one-minute UTC event-time tumbling windows** with a
5-second watermark: at least 3 distinct counterparties and USD 10,000 total
produce `FAN_OUT`/`FAN_IN`. USD 25,000 is high severity; otherwise medium.
These are demo screening thresholds, not a calibrated fraud model.
Alerts have deterministic MD5 identifiers for deduplication (not security).

Watermarks advance with new event times, not wall-clock waiting. Publish a batch,
wait at least 70 seconds, then publish another current-time batch to advance the
watermark beyond the first window. Events crossing a window boundary can split
a small batch; repeat with a batch published early in a minute. Idle Kafka
partitions must not hold back the watermark: configure the deployed engine's
source-idleness policy, and verify in Flink metrics.

Iceberg commits become visible after successful checkpoints. Do not request a
case until its payment evidence is queryable. Delivery is not globally exactly
once: consumer/app caches deduplicate IDs; raw Iceberg replay may contain
duplicates. The graph views group by event ID. Preserve checkpoint/savepoint
state during restarts; don't reset offsets on an active deployment.

## 6. PuppyGraph is core: dummy now, Marketplace engine later

The app invokes graph enrichment **before every case-agent call**. Results
contain provider, seed account, directed cycles, linked accounts, query ID and
limitations. The investigator may inspect enrichment before drafting.
The dummy uses only supplied synthetic evidence and is always labeled in UI
and the saved case, never represented as a query against an installed engine.

For the actual engine:

1. Install PuppyGraph through the **AWC Marketplace** option available to your
   organization, using approved sizing, networking, credentials and licensing.
   This guide does not claim that deployment has occurred.
2. Connect to the same governed evidence. PuppyGraph supports Trino and Iceberg
   sources; use its installed release's Schema Builder. For Trino, use
   `graph_accounts` and `graph_payments` views and the actual supported JDBC
   authentication. AWC's bearer auth must be supported by that connector or an
   approved identity mechanism; don't put a JWT in a password field blindly.
   Direct Iceberg may require materialized deduplicated accounts/edges rather
   than Trino views. Keep access governed and storage grant-compatible.
3. Map graph schema:

| Element | Relational source | Key / mapping |
|---|---|---|
| Vertex label `account` | `axon.axon_fraud.graph_accounts` | `account_id` unique ID and string property |
| Edge label `payment` | `axon.axon_fraud.graph_payments` | `event_id` unique ID and string property |
| Edge source | `source_account_id` | references `account.account_id` |
| Edge destination | `destination_account_id` | references `account.account_id` |
| Edge properties | event time, amount, currency | preserve underlying payment values |

4. Validate account/edge counts and a known synthetic loop in PuppyGraph Query UI.
   Use the native bound traversals in `server/graph.js`. Queries restrict edges
   to event IDs retrieved from Lakehouse, search 2–5 hops and cap at 20 cycles.
   Node/edge labels must match exactly.
5. Configure `GRAPH_PROVIDER=puppygraph`, `PUPPYGRAPH_GREMLIN_URL=wss://<host>/gremlin`,
   `PUPPYGRAPH_USERNAME` and `PUPPYGRAPH_PASSWORD`. Match the installed server's
   TinkerPop version (this app uses the 3.7 client). Use the actual Marketplace
   TLS port/ingress; never assume public access to port 8182.
6. Restart and analyze a real stream alert. Inspect the returned provider and
   query ID. Native query errors stop drafting, **never switch to dummy**.

Optional deployment-specific HTTP adapter: set `PUPPYGRAPH_ADAPTER_URL` instead
of the native Gremlin URL. This is an **app-defined bridge contract**, not an
asserted native PuppyGraph API path:

```json
{"account_id":"SYN-A100","max_hops":5,"max_cycles":20,"event_ids":["SYN-example-001"]}
```

Return:

```json
{"provider":"puppygraph","account_id":"SYN-A100","cycles":[],
 "linked_accounts":["SYN-A100"],"query_id":"actual-trace-id",
 "limitations":["Bounded to the supplied evidence; no criminal-intent inference."]}
```

The app validates cycle closure and that every returned cycle edge exists in
the supplied evidence. No local graph result may be relabeled `puppygraph`.
The browser graph shows at most 12 accounts; full bounded analysis remains in
the case evidence.

## 7. Deploy the Agent Studio case agent

Agent Studio had **zero deployed agents** during inspection. Deploy and
configure a real agent before enabling drafting:

1. Select an approved model/runtime; set model credentials in the deployment's
   secret store. Use [`agent-instructions.txt`](../integrations/agent-instructions.txt).
2. Give the agent only the provided evidence and required invocation access;
   it does not need tools that change accounts or approve cases.
3. Test the deployment using the **actual generated invocation example** from
   its deployed UI/API. Record its request/response contract and authentication.
4. Map that native request/response to the app's normalized adapter below.
   Native Agent Studio paths/envelopes vary; this repository intentionally
   does not invent an invocation URL or claim a bridge is deployed.
5. Inject the resulting HTTPS endpoint as `AGENT_DRAFT_URL`; use AWC automatic
   bearer auth or `AGENT_TOKEN` only if a distinct deployment token is required.

App-defined adapter receives `POST` JSON `{instruction, evidence}`. Evidence
contains the stream alert, bounded two-hop Lakehouse payments (latest 500),
Harmony ownership/classification/declared lineage, graph provider/results and
explicit limitations. It must return:

```json
{"narrative":"Actual evidence-grounded agent output, at least 50 characters.",
 "model":"actual-model-id","invocation_id":"actual-deployment-trace-id"}
```

The adapter must obtain identifiers from the runtime, not fabricate them.
Inspect and validate generated content before approval. **Live mode** has no template
or local-model substitute. Failed or missing invocations create no live case.
Explicit Sample demo mode uses a labeled deterministic template in its separate store.
Drafts retain the complete evidence snapshot and graph provenance.

## 8. Build and run the web app

```bash
cd mule-ring-demo
npm ci
npm test
npm run check
npm run build
npm start
```

Open `http://127.0.0.1:4310`. In **AWC connections**, refresh and inspect each
status. `configured` does not mean `verified`; job RUNNING does not prove records
have flowed. No secret values appear in service-status responses.

For a container:

```bash
docker build -t axon-mule-workbench .
docker volume create axon-mule-data
docker run --name axon-mule-workbench --env-file .env \
  -e HOST=0.0.0.0 -e DATA_DIR=/app/data \
  -p 127.0.0.1:4310:4310 -v axon-mule-data:/app/data axon-mule-workbench
```

Set `APP_API_TOKEN` before binding beyond loopback. Keep the published port on
loopback or behind authenticated TLS ingress. Container `.env` syntax must be
Docker-compatible (unquoted raw values; omit multiline values). Never bake `.env`
into the image. Mount private CA files and set their paths as needed.
Enter only the **app** access token in the browser's session field; all AWC
credentials remain server-side. The token stays in memory and is lost on reload.
For multi-user production, replace the shared demo token/reviewer setting with
enterprise SSO/RBAC and trusted per-user identity; this app is not that system.

## 9. Verify the complete demo

For offline rehearsal, first select **Sample demo**, inspect its seeded signals,
analyze linked accounts, draft the sample case and approve it with a rationale.
Confirm the narrative says **not Agent Studio output**. Download a case JSON and
filtered CSV, then switch to **Live AWC** and confirm sample records disappear.
The following steps verify the actual live integrations:

1. Generate a batch. Verify **unsent synthetic staging**, working charts and the
   dummy graph if selected. This alone is not a live-service demonstration.
2. Exercise table search, channel filter, sort headers, selection, page size
   and pagination. Clear the view; original records and counts remain unchanged.
3. Publish. Confirm Kafka acknowledgment, switch to **AWC stream**, and see
   consumed events. Stage/publish later events to advance Flink watermarks.
4. Verify actual alerts in the detection queue and the Flink job's output topic.
   Do not inject a fake alert to hide a broken pipeline.
5. Verify the corresponding rows through Trino and ownership/lineage through
   Harmony. Allow Iceberg checkpoints to complete.
6. Select an alert → **Analyze linked accounts**. Inspect provider/cycles and
   limitations. If PuppyGraph is not installed this must say `dummy`.
7. **Draft selected case**. The backend re-fetches evidence/governance and
   re-runs core graph enrichment, then invokes the real deployed agent.
8. Inspect the brief and expandable evidence. Enter a review rationale and
   approve. The reviewer comes from server configuration, not an editable client
   request field. Approval records reviewer, time and rationale; it does not
   freeze an account or file a regulatory report.
9. Restart the app and confirm cases/approvals persist in `DATA_DIR`.

Record evidence: deployment IDs/versions, Flink job/checkpoint IDs, topic offsets,
event IDs, Harmony qualified name, graph provider/query ID and agent invocation
ID. Redact secrets and customer/personal information from all screenshots.

## 10. Troubleshooting and operational limits

| Symptom | Action |
|---|---|
| Sign-in HTML or 302 from API | Use the actual API URL and server-side AWC credentials; an SSO page is not JSON success |
| Token exchange 400/401/403/503 | Check exact contract, access-key validity, Ranger policy, endpoint and service state; no JWT fallback unless selected |
| Kafka blocked | Check broker listener routing, CA, mechanism and topic/group ACLs, then restart |
| No alert despite published events | Inspect job failure, late events, minute boundary split, watermark progress and idle partitions |
| Table evidence missing | Check Iceberg connector compatibility, checkpoints, Harmony grants, storage health and Trino catalog |
| Harmony 403 or missing properties | Fix Ranger grants; apply governance properties; `glue` is not a Harmony catalog |
| PuppyGraph query blocked | Check graph labels, IDs, WSS/TinkerPop version, credentials and underlying data-source access |
| No case-agent endpoint | Deploy agent and map actual invocation response; never substitute a sample narrative |
| Invalid Kafka message | Consumer intentionally fails visibly; quarantine/correct the source and resolve its offset with the platform owner |
| Duplicate/replayed events | Preserve checkpoints; inspect IDs; graph views deduplicate; review raw table before aggregation |

This single-process workbench stores up to 5,000 recent consumed events/alerts,
20,000 published IDs and unbounded case snapshots in a local atomic JSON file.
Use a private persistent volume; monitor disk usage and back up the state file.
Recent counts are cache counts, not authoritative lifetime totals. A crash after
Kafka acknowledgment but before local recording can permit replay; there is no
cross-system transaction. Restarting with a new group replays retained records.
Cases may contain sensitive evidence if adapted beyond synthetic data; use an
audited database, encryption, RBAC, per-user identity, pagination/retention,
rate limiting and durable audit events before any real banking use.

Stop only this app/container when finished. Do not delete shared topics, catalogs,
tables, engines or secrets without the platform owner's approval.

## References

- [Project Axon AWC baseline](https://github.com/cloudera/End2EndLabs/tree/main/Project-Axon/AWC)
- [AWC access keys and tokens](https://docs.cloudera.com/cloudera-anywhere-cloud/2.0/apps-and-ai/topics/awc-access-keys-api-tokens-overview.html)
- [Environment API Explorer: token exchange](https://console.awc.coedemoga.clouderapartners.click/docs/#awc-auth/tag/access-keys/POST/api/v1/auth/access-keys/token)
- [Iceberg Flink configuration](https://iceberg.apache.org/docs/latest/flink-configuration/)
- [Trino REST catalog configuration](https://trino.io/docs/current/object-storage/metastores.html#rest-catalog)
- [PuppyGraph Gremlin drivers](https://docs.puppygraph.com/querying/querying-using-gremlin/)
- [PuppyGraph Trino connection](https://docs.puppygraph.com/connecting/connecting-to-trino/)
