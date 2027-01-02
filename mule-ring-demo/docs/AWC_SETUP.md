# Set up, integrate and run Project Axon mule-ring intelligence on AWC

**Created by Partner SE Team**

Kuldeep Sahu and CoE Team

This is the standalone operator guide: obtain the code, configure identities and
engines, create the additional data objects, run the web app, verify the flow,
and extend its data contract. Console actions and environment/API methods are
both described. No credentials from a particular workstation are required.

```bash
git clone --branch kuldeepsahu1105-mule-ring-detection-demo \
  https://github.com/kuldeepsahu1105/cloudera-awc-usecase-artifacts.git
cd cloudera-awc-usecase-artifacts
```

Requires Node.js 24+, npm, network access to the chosen AWC services, permission
to create the dedicated demo resources, and an approved model/runtime for live
case drafting. Docker is optional. For an isolated rehearsal, install/build/run
as in section 8 and explicitly choose Sample demo; AWC credentials are not needed
for that mode.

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

Observations from December 30, 2026 to January 1, 2027 are a snapshot, not
continuing availability:

| Component | Evidence | Still required |
|---|---|---|
| AWC identity / console | Real access-key exchange and authenticated deployment discovery succeeded | Keep the key valid and least-privileged; interactive console actions still require browser sign-in |
| Lakehouse Engine | Actual Trino queries and app health passed; `glue`, `harmonycatalog`, `system` discovered; three dedicated Iceberg v2 tables and two graph views created; an approval was written to `case_decisions`; Flink streamed 120 rows into `payment_events` and 10 into `mule_alerts`, and a case draft read that evidence from a pinned snapshot | Longer-running ingestion and credential renewal |
| Streams Messaging | Authenticated three-broker Kafka connection; scoped Ranger policies and both demo topics created; synthetic events published, consumed by the app and the Flink jobs, and alerts written back by detection | Keep permissions scoped |
| Streaming Analytics | Authenticated project API connected; connector registrations verified; after the private DNS fix (section 5), all three jobs ran with completed checkpoints and produced alerts and table rows | Jobs do not restart by themselves after a failure |
| Harmony Catalog | Existing INTERNAL `harmonycatalog` reused; native management/config/loadTable/updateTable and app metadata check passed; Flink wrote through its Iceberg REST catalog; lineage labels updated to observed after the jobs were seen running | Labels are set by hand; reapply if the jobs or tables change |
| AI Gateway and Inference | `axon-model-endpoint` and `maui-bedrock` report running; an authenticated synthetic prompt to `axon-model-endpoint` returned a model response and invocation ID | Confirm the intended model is approved for the data |
| Agent Studio | Case agent published and deployed; `npm run test:draft` drafted a brief from synthetic evidence through it (section 7.4) | Approve the external model route for the data, or fix the self-hosted `axon-mule-caii` model, whose connection test fails authentication |
| PuppyGraph | User identifies AWC Marketplace option; not installed here | Marketplace deployment and graph mapping; dummy is selected until then |

Only the dedicated schema, tables, views and their metadata were provisioned;
existing Axon Glue tables and shared engines were not replaced. Successful
metadata/table checks do not prove every object-store service or streaming path
is healthy. The streaming path was verified on January 1, 2027 with synthetic
events; **full acceptance still lacks** PuppyGraph.
No direct Trino inserts, local screening or template case text were used to
disguise those gaps.

### Choose the setup method

| Component | Manual console method | Environment/API method | Success evidence |
|---|---|---|---|
| Identity / engines | Sign in, inspect Deployed experiences, create workload access key in My Profile | Inject `AWC_*`; run the read-only discovery example below against documented console APIs | Token exchange succeeds; correct engine IDs/endpoints returned |
| CSM | Open Surveyor; administrator creates the two topics and assigns Ranger/topic/group permissions | `KAFKA_*`; approved Kafka admin CLI with private client properties, section 3 | Authorized producer acknowledgment **and** consumer observation |
| Harmony / Trino | Reuse an INTERNAL warehouse; run rendered DDL in Lakehouse SQL UI | `HARMONY_*`, `TRINO_*`; native REST discovery/governance example, section 4 | Namespace/table/views and real metadata load; later, streamed rows |
| CSA | Use Streaming SQL Console to register dependencies and submit two jobs | `STREAMING_API_URL` checks project API; render SQL from `.env`; use the deployment's documented job-submission API if automating | API connected separately; both jobs RUNNING, checkpoints and actual sink/output records for full acceptance |
| PuppyGraph | Install Marketplace engine; map vertices/edges in Schema Builder | Explicit `GRAPH_PROVIDER` and native WSS settings, section 6 | Native query ID and evidence-supported cycles; dummy remains labeled otherwise |
| Agent Studio | Check the deployment and model list in the Studio UI | `npm run agent -- publish`, `deploy`, `status`; set `AGENT_CHAT_URL` and `AGENT_CHAT_MODEL`, section 7 | `npm run test:draft` returns a narrative, model and run ID |
| Web app | Build/start locally or run the Docker image | `.env`, secret manager or orchestrator injection; no startup prompts | HTTP UI/API, isolated modes, timestamped checks and pending human-review case |

The SQL renderer **does not deploy engines or submit jobs**. A configured URL is
not proof that an integration works. Never grant broad privileges or change
shared engines to work around an authorization error.

### Live (default) and explicit Sample demo mode

The app starts in **Live AWC** mode (`DATA_MODE=live`). Missing live services
remain blocked. It never switches to sample data because a service request fails.
For an offline demonstration, select **Sample demo** in the data-mode switch.
This explicitly selected mode uses seeded local payments (the current 24-payment
ring plus two older ones), a local fan-in/out reference detector, illustrative
metadata, dummy graph analysis and a deterministic **sample case template**, not
an AI/Agent Studio response. Three sample case tickets are pre-filled: two
approved and one awaiting review. The current ring is left open for you to draft.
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
| Harmony Catalog | Reuse an existing INTERNAL warehouse where authorized (`harmonycatalog` in the verified environment); namespace `axon_fraud`, governed storage and Ranger grants |
| Lakehouse Engine | Healthy Trino engine with the chosen Harmony-backed Iceberg REST catalog; preserve existing `glue` catalog |
| PuppyGraph Marketplace | Network access to the same governed tables, graph schema mapping, WSS Gremlin endpoint; install later if not licensed/deployed |
| Agent Studio | Agent runtime, a model the agent can call, and permission to publish and deploy agents (section 7) |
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
| `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` | `oauthbearer` uses automatic AWC token exchange; explicit `scram-sha-512`, `scram-sha-256` or `plain` require their own username/password |
| `KAFKA_PAYMENTS_TOPIC`, `KAFKA_ALERTS_TOPIC`, `KAFKA_GROUP_ID` | Topics and stable app consumer group |
| `KAFKA_FLINK_SASL_MECHANISM`, `KAFKA_JAAS_CONFIG` | Optional uppercase override; otherwise mirrors Node mechanism. OAuth JAAS/token callback generated from `AWC_*`; complete JAAS required for non-OAuth listeners |
| `TRINO_URL`, `TRINO_USER`, `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_PAYMENTS_TABLE` | Query endpoint and evidence relation |
| `HARMONY_URL`, `HARMONY_WAREHOUSE`, `DEMO_DATA_OWNER` | Native Iceberg REST metadata and SQL governance ownership |
| `STREAMING_API_URL`, `STREAMING_API_TOKEN` | CSA origin for authenticated project API connectivity; optional distinct bearer token |
| `STREAMING_STATUS_URL`, `STREAMING_TOKEN` | Authenticated status URL for the **detection job**; optional distinct bearer token |
| `GRAPH_PROVIDER` | Explicit `dummy` or `puppygraph`; never changes automatically on failure |
| `PUPPYGRAPH_GREMLIN_URL`, `PUPPYGRAPH_USERNAME`, `PUPPYGRAPH_PASSWORD` | Native Gremlin WSS client credentials |
| `PUPPYGRAPH_ADAPTER_URL`, `PUPPYGRAPH_TOKEN` | Optional gateway alternative to native Gremlin |
| `AGENT_STUDIO_REGISTRY_URL`, `AGENT_STUDIO_REGISTRY_TOKEN` | Agent Studio model-registry origin for authenticated connectivity; optional distinct bearer token |
| `AGENT_CHAT_URL`, `AGENT_CHAT_MODEL` | Deployed Agent Studio agent and the model it should use; section 7 |
| `AGENT_STUDIO_ARTIFACTS_URL`, `AGENT_STUDIO_FACTORY_URL` | Used only by `npm run agent` to publish and deploy |
| `AGENT_DRAFT_URL`, `AGENT_TOKEN` | Optional custom case-agent adapter; optional distinct bearer token |
| `AI_INFERENCE_URL`, `AI_INFERENCE_MODEL`, `AI_INFERENCE_TOKEN` | Direct model drafting when no agent is set; see section 7 |
| `FLINK_CLIENT_ID`, `FLINK_CLIENT_SECRET` | Optional separate identity rendered into the Flink SQL |

Set all nonsecret endpoint values from your environment. Observed coedemoga values:

| Purpose | Observed URL |
|---|---|
| Console | `https://console.awc.coedemoga.clouderapartners.click` |
| Token exchange | `https://console.awc.coedemoga.clouderapartners.click/api/v1/auth/access-keys/token` |
| Trino | `https://c007-coedemoga-cl-e6b59e.coedemoga-cle-cluster.coedemoga.clouderapartners.click` |
| Kafka bootstrap | `coedemoga-csm-kafka.coedemoga-csm-cluster.coedemoga.clouderapartners.click:8443` (Kafka TLS/SASL, not an HTTP API) |
| Streaming SQL Console | `https://coedemoga-csa-csa-ssb-sse.coedemoga-csa-cluster.coedemoga.clouderapartners.click/` |
| Harmony REST | `https://coedemoga-cle-harmony-catalog-api.coedemoga-cle-cluster.coedemoga.clouderapartners.click/api/catalog` |
| Harmony API docs | `https://coedemoga-cle-harmony-catalog-api.coedemoga-cle-cluster.coedemoga.clouderapartners.click/docs` |
| Agent Studio | `https://studio.coedemoga-cas-cluster.coedemoga.clouderapartners.click/` |
| Agent Studio model registry | `https://llm-endpoints.coedemoga-cas-cluster.coedemoga.clouderapartners.click` |
| AI Gateway and Inference | `https://coedemoga-caii-2-caii.coedemoga-caii2-cluster.coedemoga.clouderapartners.click` |

These are not public unauthenticated APIs. Replace with your own environment
values. Do not paste credentials, JWTs, cookies or secret-bearing screenshots in
chat, issues or commits.

For this verified environment, the additional nonsecret settings are:

```dotenv
KAFKA_SASL_MECHANISM=oauthbearer
KAFKA_USERNAME=
KAFKA_PASSWORD=
TRINO_CATALOG=harmonycatalog
TRINO_SCHEMA=axon_fraud
TRINO_PAYMENTS_TABLE=payment_events
HARMONY_WAREHOUSE=harmonycatalog
DEMO_DATA_OWNER=Project Axon demo
GRAPH_PROVIDER=dummy
DATA_MODE=live
ALLOW_SAMPLE_MODE=true
```

Copy the endpoint values above into the corresponding `.env` fields. Store
`AWC_CLIENT_ID` and `AWC_CLIENT_SECRET` only in the owner-readable `.env`, the
owner-only `data/private-awc-runtime.json` (read by `npm start` and the setup and
Flink commands), or inject them at process start from your secret manager. Do not put their values in
shell arguments, command history or browser JavaScript. A private environment map
may be loaded by your own launcher; no session-specific helper is required.

#### Read-only environment-driven discovery

After `npm ci`, run this from `mule-ring-demo`. It uses the same token provider as
the app, keeps the token in memory, and prints only nonsecret deployment/catalog
metadata. It does not create resources:

```bash
node --env-file=.env --input-type=module <<'JS'
import { loadPrivateEnv } from './server/private-env.js';
import { configFromEnv } from './server/config.js';
import { createTokenProvider } from './server/auth.js';
import { requestJson, queryTrino } from './server/services.js';
await loadPrivateEnv();
const c = configFromEnv();
const token = await createTokenProvider(c.auth, { request: requestJson }).getToken();
const origin = new URL(c.auth.url).origin;
const engines = await requestJson(`${origin}/api/v1/console/engine-deployments?limit=100`, { token });
const types = new Set(['kafka-plugin', 'cloudera-streaming-analytics', 'agent-serving-factory']);
console.log(engines.data.filter(e => types.has(e.engine_type)).map(e => ({
  id: e.engine_deployment_id, type: e.engine_type, status: e.status,
  endpoints: (e.endpoints || []).map(p => {
    const u = new URL(p.url);
    return { name: p.name, url: u.origin + u.pathname };
  })
})));
console.log(await queryTrino({ ...c.trino, token }, 'SHOW CATALOGS'));
JS
```

The console API Explorer is under `/docs/`; its actual specification is
`/docs/specs/awc-console.yaml`. Deployment details are available at
`GET /api/v1/console/engine-deployments/{id}`. Use the actual IDs returned for
your environment, not IDs copied from another installation.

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
With `KAFKA_SASL_MECHANISM=oauthbearer`, Kafka's OAuth callback uses this same
renewable token provider. SCRAM/PLAIN and native PuppyGraph SASL use their own
credentials; an AWC access-key secret is not a SCRAM password.

## 3. Cloudera Streams Messaging (CSM): setup, topics and producer

CSM is the Kafka transport, not the Streaming Analytics SQL engine:

1. In AWC **Deployed experiences**, select the existing Streams Messaging
   deployment. If absent, ask the platform owner to provision the Streams
   Messaging experience/blueprint for this environment and wait for readiness.
2. Open its service UI (the observed environment routes through
   `/data-apps/surveyor-plugin/coedemoga-csm-surveyor`). Confirm brokers are
   healthy before creating topics.
3. Obtain the external/bootstrap listener advertised to the **app's network**.
   Have the administrator confirm TLS trust and the actual listener mechanism.
   The observed AWC listener accepts OAUTHBEARER with the access-key provider.
   Other listeners may require separately provisioned SCRAM/PLAIN credentials.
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
  --create --if-not-exists --topic axon.payments.v1 --partitions 1 --replication-factor <supported-factor>
kafka-topics.sh --bootstrap-server <brokers> --command-config <secure-client.properties> \
  --create --if-not-exists --topic axon.mule-alerts.v1 --partitions 1 --replication-factor <supported-factor>
```

Use replication supported by the deployed cluster (typically 3 only if at least
3 brokers exist). The app does not auto-create topics. Grant the app Write on
payments, Read on payments/alerts and Read on its consumer group; detection
reads payments and writes alerts; the Iceberg sink independently reads payments.

One partition keeps this small demo's event-time progress easy to inspect;
production partitioning is a separate sizing decision. For an OAuth-capable Kafka
CLI, create owner-only `secure-client.properties` outside the repository with
`security.protocol=SASL_SSL`, `sasl.mechanism=OAUTHBEARER`, the supported secured
OAuth login callback, exact token endpoint and client-credential JAAS options.
Use your platform's secret provider where available. Those are Java-client
settings, not a reason to pass a token on the command line.

**Observed setup:** topic creation initially returned
`TOPIC_AUTHORIZATION_FAILED` (29). On December 30, 2026, the current authorized
administrator created two Ranger policies on `kafka-coedemoga-csm` for the
authenticated workload identity only:

1. `axon-mule-demo-topics`: exact topic resources `axon.payments.v1` and
   `axon.mule-alerts.v1`, with `create`, `describe`, `publish` and `consume`.
2. `axon-mule-demo-groups`: exact consumer groups `axon-mule-workbench`,
   `axon-flink-detection-v1` and `axon-flink-lakehouse-v1`, with `describe`
   and `consume`.

No wildcard or cluster-wide administrator permission was granted. The two topics
were created with one partition and three replicas. After policy propagation,
the app connected and published and consumed 24 explicitly synthetic events.
These permissions are for the observed identity; use separate, least-privilege
app and Flink identities in production and authorize each separately.

**Manual method:** sign in to the deployed Authorization UI as a permitted
administrator, select the CSM Kafka Ranger service, and create the two resource
policies above for the actual workload identity. Check the names and access types
against the installed Ranger service definition, create the topics through the
approved console or Kafka CLI, then restart the app and test. Metadata
authentication alone is not write/read authorization.

**API method:** the observed Ranger API is
`https://ui-authz-c001-coedemoga-ca-f48d8a.coedemoga-caw-cluster.coedemoga.clouderapartners.click/service/public/v2/api/policy`.
Authenticate using the server-side AWC access-key exchange in section 2. First
`GET` policies to check for existing names; do not overwrite or duplicate them.
For each new policy, `POST` a JSON object with `service`, `name`, `policyType: 0`,
`isEnabled: true`, `isAuditEnabled: true`, the exact topic or consumergroup
`resources` (`values`, `isExcludes: false`, `isRecursive: false`), and
`policyItems` containing the actual workload `users`, allowed access types and
`delegateAdmin: false`. Verify the stored policy and wait for broker propagation
before creating topics. Never put access keys or tokens in policy names,
resources, logs or commands. Follow local security approval and use the exact
Ranger endpoint and Kafka service for your environment.

For an authorized single-identity demo, the following creates those exact
policies; it **changes Ranger authorization** and stops if either name already
exists. `RANGER_ADMIN_URL` and `RANGER_KAFKA_SERVICE` are nonsecret values
obtained from the target environment. Run from `mule-ring-demo` with the
authorized identity's AWC configuration loaded as described in section 2:

```bash
RANGER_ADMIN_URL=https://your-authorization-host \
RANGER_KAFKA_SERVICE=your-kafka-service \
node --env-file=.env --input-type=module <<'JS'
import { loadPrivateEnv } from './server/private-env.js';
import { configFromEnv } from './server/config.js';
import { createTokenProvider } from './server/auth.js';
import { requestJson } from './server/services.js';
await loadPrivateEnv();
const c = configFromEnv();
const ranger = new URL(process.env.RANGER_ADMIN_URL);
if (ranger.protocol !== 'https:' || ranger.username || ranger.password ||
    ranger.pathname !== '/' || ranger.search || ranger.hash)
  throw new Error('RANGER_ADMIN_URL must be an HTTPS origin without credentials.');
const service = process.env.RANGER_KAFKA_SERVICE;
if (!service) throw new Error('Set RANGER_KAFKA_SERVICE.');
const token = await createTokenProvider(c.auth, { request: requestJson }).getToken();
const identity = await requestJson(`${new URL(c.auth.url).origin}/api/v1/auth/me`, { token });
if (!identity.username) throw new Error('Authenticated workload identity is unavailable.');
const url = `${ranger.origin}/service/public/v2/api/policy`;
const current = await requestJson(url, { token });
const specs = [
  { name: 'axon-mule-demo-topics', kind: 'topic',
    values: [c.paymentsTopic, c.alertsTopic], access: ['create', 'describe', 'publish', 'consume'] },
  { name: 'axon-mule-demo-groups', kind: 'consumergroup',
    values: [c.groupId, 'axon-flink-detection-v1', 'axon-flink-lakehouse-v1'],
    access: ['describe', 'consume'] }
];
if (!Array.isArray(current) || specs.some(s =>
  current.some(p => p.service === service && p.name === s.name)))
  throw new Error('Unexpected policy inventory or a demo policy already exists; inspect it manually.');
for (const spec of specs) {
  if (spec.values.some(value => !value || /[*?]/.test(value)))
    throw new Error('Only exact resource names are allowed.');
  await requestJson(url, { token, method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ service, name: spec.name, policyType: 0,
      isEnabled: true, isAuditEnabled: true,
      resources: { [spec.kind]: { values: spec.values, isExcludes: false, isRecursive: false } },
      policyItems: [{ users: [identity.username], delegateAdmin: false,
        accesses: spec.access.map(type => ({ type, isAllowed: true })) }] })
  });
  console.log(`Created ${spec.name}`);
}
JS
```

If the second `POST` fails, the first policy can already exist; inspect it
before retrying instead of overwriting it. The policies grant the authenticated
identity, not another user's account or Flink's separate service identity.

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
Harmony Catalog.** Keep it unchanged. Reuse an authorized INTERNAL Harmony
warehouse and its Trino catalog where available. This run found and reused
`harmonycatalog`; creating an extra `axon` warehouse was unnecessary. If no suitable
warehouse exists, provision one with the platform owner and a healthy S3/COS bucket,
and Ranger policies for catalog/namespace/table metadata and `table-data-read`
or `table-data-write` as appropriate. Catalog creation is the separate
management API (`/api/management/v1`); use the documented UI/API request body,
not an invented import command.

The app uses the documented Iceberg REST API:

1. `GET ${HARMONY_URL}/v1/config?warehouse=${HARMONY_WAREHOUSE}` to obtain `prefix` from overrides/defaults.
2. `GET ${HARMONY_URL}/v1/{prefix}/namespaces/axon_fraud/tables/payment_events`.
3. Validate real Iceberg table metadata and required ownership/lineage properties.

Ranger denials are HTTP 403. A metadata property is **not** an access policy.
The app does not create policies or alter metadata.

If the chosen Harmony catalog is not already exposed by Lakehouse Engine, add a
catalog using
[`integrations/trino-axon.properties.example`](../integrations/trino-axon.properties.example).
Its REST OAuth2 and vended-credential options are version-dependent: confirm
support in your engine before applying. Secret-inject access credentials.
For COS use its working HTTPS endpoint and path-style access if required.
If the engine cannot use this REST catalog, **stop and record the blocker**;
do not relabel an unrelated Glue table as Harmony-integrated.

Create the namespace, the Iceberg tables and the graph views with one command
(it runs [`lakehouse.sql`](../integrations/lakehouse.sql) through Lakehouse
Engine and is safe to repeat):

```bash
npm run lakehouse:setup              # create, then verify
npm run lakehouse:setup -- --verify  # row counts and snapshot IDs only
```

You can instead paste `generated/lakehouse.sql` (from `npm run render:awc`) into
the Lakehouse SQL editor. `CREATE OR REPLACE VIEW` updates only this use-case's
`graph_*` views. It does not modify existing Axon analytics.

| Iceberg table or view | Role in the use case |
|---|---|
| `payment_events` | Evidence behind each case |
| `mule_alerts` | History of Flink detections, queryable and chartable |
| `case_decisions` | Who approved which case, against which evidence snapshot |
| `graph_accounts`, `graph_payments` | The graph model PuppyGraph reads |

Verified on coedemoga: all three tables exist in Harmony's
`harmonycatalog.axon_fraud` namespace as Iceberg format v2 (listed through the
Harmony REST API and queried through Lakehouse Engine). They were empty at that
point, so this is not a streaming acceptance test. More queries, including
Iceberg time travel, are in the [artifact index](../integrations/README.md).

#### Native metadata method when a Flink session is not ready

The manual alternative is the catalog's supported metadata editor, if available.
The equivalent environment-driven method below was verified against native
Iceberg REST. Run only after applying `generated/lakehouse.sql` in the Lakehouse
SQL console and setting `DEMO_DATA_OWNER`. It updates only the configured table,
uses an optimistic UUID requirement, and labels undeployed stages truthfully:

```bash
node --env-file=.env --input-type=module <<'JS'
import { loadPrivateEnv } from './server/private-env.js';
import { configFromEnv } from './server/config.js';
import { createTokenProvider } from './server/auth.js';
import { requestJson } from './server/services.js';
await loadPrivateEnv();
const c = configFromEnv();
if (!process.env.DEMO_DATA_OWNER) throw new Error('Set DEMO_DATA_OWNER first.');
const token = await createTokenProvider(c.auth, { request: requestJson }).getToken();
const root = c.harmony.url.endsWith('/api/catalog') ? c.harmony.url : `${c.harmony.url}/api/catalog`;
const settings = await requestJson(`${root}/v1/config?warehouse=${encodeURIComponent(c.harmony.warehouse)}`, { token });
const prefix = settings.overrides?.prefix ?? settings.defaults?.prefix;
if (!prefix) throw new Error('No catalog prefix returned; inspect the native config contract.');
const tableUrl = `${root}/v1/${prefix.split('/').map(encodeURIComponent).join('/')}/namespaces/${c.trino.schema}/tables/${c.trino.table}`;
const loaded = await requestJson(tableUrl, { token });
const uuid = loaded.metadata?.['table-uuid'];
if (!uuid) throw new Error('Expected native Iceberg table metadata.');
// Set LINEAGE_OBSERVED=yes only after `npm run flink:jobs -- status` shows RUNNING.
const observed = process.env.LINEAGE_OBSERVED === 'yes';
const planned = observed ? '' : 'Planned (not deployed): ';
await requestJson(tableUrl, {
  token, method: 'POST', headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    requirements: [{ type: 'assert-table-uuid', uuid }],
    updates: [{ action: 'set-properties', updates: {
      owner: process.env.DEMO_DATA_OWNER,
      classification: 'synthetic,financial-demo',
      'axon.source.status': observed ? 'observed-running' : 'awaiting-stream-deployment',
      'axon.lineage': JSON.stringify([
        `${planned}Streams Messaging:${c.paymentsTopic}`,
        `${planned}Streaming Analytics:axon_mule_payments_lakehouse`,
        `Harmony Catalog:${c.harmony.warehouse}`,
        `Lakehouse Engine:${c.trino.catalog}.${c.trino.schema}.${c.trino.table}`
      ])
    }}]
  })
});
console.log('Native governance properties saved; verify them in AWC services.');
JS
```

Use the management API only for catalog administration. Its observed catalog
record uses `storageConfigInfo`, not a guessed `storageConfig` field. Do not
recreate an existing catalog or assume the warehouse name is always `axon`.
After actual stream acceptance, rerun the block above with `LINEAGE_OBSERVED=yes`
to replace the planned lineage/status labels with the running job and topic.
Properties alone do not create lineage execution or Ranger grants.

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
5. Follow the job deployment sequence below. Record job IDs. Verify RUNNING
   state **and** successful checkpoints and input/output metrics in the Flink
   job UI.

### Check private DNS for Kafka before deploying

Do this once per AWC environment. It applies when the platform domain is a
Route 53 **split-horizon pair**: a public and a private hosted zone with the same
name. Inside the cluster VPC the private zone answers for that whole domain and
never falls back to the public one. A Kafka name that exists only in the public
zone therefore works from your laptop and fails in Flink with
`No resolvable bootstrap urls given in bootstrap.servers`.

Both the bootstrap name and **every broker name** are needed.

You need the AWS CLI, a profile for the account that owns the zones, and
`KAFKA_BROKERS` set. `check` only reads. It lists each Kafka record from the
public zone as `present` or `MISSING` in the private zone, and exits with code 2
if any are missing. `apply` creates only the missing `A`/`CNAME` records, as
copies of the public ones, and never overwrites a record.

> `apply` changes a zone that the whole platform uses. Get the platform or DNS
> owner's approval first.

**Interactive**

```bash
export AWS_PROFILE=<profile>
npm run dns:private -- check
npm run dns:private -- apply     # prompts: type "yes" to create the records
npm run dns:private -- check     # every line "present"; pods can take 15 minutes to see it
```

**Non-interactive** (CI or a script)

```bash
export AWS_PROFILE=<profile>              # or the standard AWS credential variables
export KAFKA_BROKERS=<bootstrap-host>:<port>
export PUBLIC_ZONE_ID=<id> PRIVATE_ZONE_ID=<id>   # only if several zones share the name
npm run dns:private -- apply --yes
npm run dns:private -- check              # exit 0 = complete, 2 = still missing
```

Without a terminal, `apply` refuses to run unless you add `--yes`.

**AWS console**

1. Open **Route 53 → Hosted zones** and the **public** zone for the domain.
   Search for `kafka` and note each bootstrap and broker `A` record and its
   load balancer.
2. Open the **private** zone with the same name. Confirm under **Hosted zone
   details** that it is associated with the cluster's VPC.
3. For each name, **Create record**: type `A`, **Alias** on, route traffic to
   **Network Load Balancer** (or the type the public record uses), the same
   Region and load balancer.

To undo, delete only the records you added from the private zone.

Other platform names can be missing for the same reason. On coedemoga, 41 public
records (Kafka included) were copied into the private zone as `A` aliases on
January 1, 2027, leaving `keycloak` as it was because it deliberately differs.
`dns:private` covers Kafka only. Records added by hand are not in Terraform
state: remove them before destroying a Terraform-managed zone (a zone with extra
records cannot be deleted), and recreate them if a load balancer is replaced.
The retained coedemoga records are listed in
[DNS_CHANGES.md](DNS_CHANGES.md).

### Create the Flink access key and deploy the jobs

**Prerequisites**

- Node.js 24 or later and a clone of this repository.
- `mule-ring-demo/.env` filled in ([section 2](#2-configure-all-inputs-through-environment--secrets)),
  including `AWC_*`, the Kafka and Trino settings and `STREAMING_API_URL`.
- Kafka topics created ([section 3](#3-cloudera-streams-messaging-csm-setup-topics-and-producer))
  and Iceberg tables ready ([section 4](#4-harmony-catalog-storage-and-lakehouse-engine)).
- A healthy Streaming Analytics engine, with `ssb_default` as your active
  project in the SQL console.
- The user who owns the key has the topic, consumer group, table and job access
  listed in [section 12](#12-ranger-cross-check-for-every-component).

**1. Create the key in the AWC console**

1. Open the **user menu → My Profile → Access keys → Create new**.
2. Name it `axon-mule-flink-demo`.
3. Save the `client_id` and `client_secret` in your secret store. Do not paste
   them into chat, tickets, source files or shell commands.

Create an **access key** (a `client_id` and `client_secret` pair), not an API
token: the jobs use the pair to request and renew their own tokens.

> **Permissions and risk.** The key inherits the permissions of the user who
> creates it. It cannot be narrowed at creation, and it does not expire. It is
> also written into the stored job SQL. A key made by an administrator therefore
> exposes administrator access to anyone who can read the job configuration.
> Prefer a dedicated least-privilege user. If you must use an admin account for
> a short demo, delete the jobs and revoke the key straight afterwards.

**2. Get the code**

For a fresh clone:

```bash
git clone --branch kuldeepsahu1105-mule-ring-detection-demo \
  https://github.com/kuldeepsahu1105/cloudera-awc-usecase-artifacts.git &&
cd cloudera-awc-usecase-artifacts/mule-ring-demo &&
npm ci
```

For an existing checkout, use its full path:

```bash
cd "/path/to/your/checkout/mule-ring-demo" && npm ci
```

Keep the `&&`. If `cd` fails, `npm` must not run in whatever directory you were
in, such as another repository. Run every later command from `mule-ring-demo`.

**3. Provide both keys**

| Key | Settings | Used for | Where it is read from |
|---|---|---|---|
| App (deployment) key | `AWC_CLIENT_ID`, `AWC_CLIENT_SECRET` | Signing in to create and manage jobs | Environment, then `.env`, then `data/private-awc-runtime.json` |
| Flink runtime key (step 1) | `FLINK_CLIENT_ID`, `FLINK_CLIENT_SECRET` | Written into the job SQL | Environment or `.env`, then `data/private-flink-runtime.json` |

The first source that has a value wins. Take an ID and its secret from the same
source. An app ID or secret already in the environment or `.env` means neither
is read from the private file.

A fresh clone has no private files. Create `.env` from the example without
replacing an existing one, and fill it in as in
[section 2](#2-configure-all-inputs-through-environment--secrets):

```bash
[ -f .env ] || cp .env.example .env
chmod 600 .env
mkdir -p data && chmod 700 data
```

Then put the app key in `.env`, or create `data/private-awc-runtime.json` in an
editor, not with a shell command that records the secret:

```json
{ "AWC_CLIENT_ID": "<id>", "AWC_CLIENT_SECRET": "<secret>" }
```

```bash
chmod 600 data/private-awc-runtime.json   # if you created it
```

Store the Flink key from hidden prompts:

```bash
npm run flink:key -- store
```

It writes `data/private-flink-runtime.json` (mode 0600, ignored by Git) and
refuses to overwrite an existing file. `flink:key -- create` makes the key
through the API instead, but Knox returns `403 KNOX_ACCESS_DENIED` when the
caller signed in with an access key, so use the console.

**Non-interactive alternative.** Skip `store` and have your secret manager set
both keys in the environment of the command. Nothing is prompted for:
`AWC_CLIENT_ID`, `AWC_CLIENT_SECRET`, `FLINK_CLIENT_ID` and
`FLINK_CLIENT_SECRET`, plus the settings from `.env`.

**Iceberg token renewal for both Lakehouse jobs.** The default
`FLINK_ICEBERG_AUTH_METHOD=access-key` configures the Flink key and token URL
for renewal with `client_credentials`. This renders
`'token-exchange-enabled' = 'false'` in both Iceberg catalogs. Set
`FLINK_ICEBERG_AUTH_METHOD=token-exchange` only when the token server supports
the OAuth token-exchange grant as well as the initial client-credentials grant.
The tested AWC token endpoint rejects token exchange, so leave the default for
that endpoint; unsupported values fail rendering.

This setting affects the two Iceberg sinks, not the detection job, which uses
Kafka OAuth or the configured SASL listener. The app's own AWC access-key/JWT
setting and Kafka listener mechanism remain independent.

For an existing deployment, update **both** Lakehouse jobs without deleting
them. Stop each sink, then update it:

```bash
npm run flink:jobs -- stop payments alerts
npm run flink:jobs -- update-auth payments alerts
```

With no job arguments, `update-auth`
processes both sinks. It changes only the catalog renewal property in saved SQL,
preserves the job ID and settings, saves and executes the job. It refuses to
change a running job; if processing both, an error on the second does not undo
an update to the first. Verify each result with `status`. The detection job has
no Iceberg catalog and is not included.

Alternatively, in the CSA UI, stop each sink, add the rendered
`token-exchange-enabled` property to its `CREATE CATALOG`, save and run it.
Do not copy credentials into tickets or logs. A UI rerun of the old SQL does not
apply the new setting.

Neither method restores Flink checkpoint or savepoint state. The two sinks only
copy records and resume from committed Kafka offsets, so records since the last
checkpoint may replay. The detection job holds window state: stopping it can
lose open windows.

Verify both sinks continue running, complete checkpoints, and write new records
after more than one token lifetime (at least 60 minutes for the observed AWC
endpoint). Until that long-running check passes, token renewal is not verified.

**Stop and start existing jobs**

```bash
npm run flink:jobs -- status             # state, checkpoints, any CSA UI mismatch
npm run flink:jobs -- stop payments      # waits until Flink confirms it stopped
npm run flink:jobs -- start payments     # runs the saved SQL under the same job ID
```

Leave out the job name to act on all three. `start` leaves running jobs alone,
never creates or deletes a job, and does not change the saved SQL. `stop` first
asks CSA to stop the job. If Flink is still running it after about 10 seconds,
`stop` cancels it through the job's Flink dashboard, and it reports `stopped`
only after confirming. Neither takes a savepoint: stopping detection loses open
pattern windows.

<a id="csa-shows-failed"></a>
**CSA shows a job as Failed while it is running**

Observed on coedemoga on 2 January 2027, for detection and payments:

| Where | What it said |
|---|---|
| CSA UI, and `GET /api/v2/projects/{project}/jobs/{id}/state` | `FAILED` |
| CSA job list, `GET /api/v2/projects/{project}/jobs` | `RUNNING` |
| The job's Flink dashboard | `RUNNING`, checkpoints completing, no exceptions |

Reloading the page does not help, because CSA's server returns `FAILED`. Run
`npm run flink:jobs -- status`: it adds `the CSA UI shows FAILED` when the two
disagree. Checkpoints that rise between runs show the job is still processing.

- **Do not press run (▶)** on such a job. CSA may start a second copy.
- CSA's own stop had no effect on the running Flink job. Use `flink:jobs -- stop`.
- Restarting payments with the script produced a healthy new Flink job, but the
  UI still showed `FAILED`. A script restart does not fix the label.
- The cause is not confirmed. The only job shown correctly was the one CSA
  recorded as last run by a signed-in user (`admin`); jobs run with the access
  key have no user. To try this, run `flink:jobs -- stop <job>`, then press ▶ in
  the CSA UI. This has **not been tested** as a fix.
- If the checkpoints are rising, you can leave the job running and ignore the
  label for the demo. Report the mismatch to the CSA platform owner.

**4. Deploy**

```bash
npm run flink:jobs -- check     # optional, read-only: keys, job SQL, API access
npm run flink:jobs -- deploy && npm run flink:jobs -- status
```

Run one deployment at a time and let it finish. The `> ... flink:jobs` banner
that npm prints first only echoes the command; it is not success. `deploy` can
also finish while a job is not `RUNNING`, so always read the status output.
`check` and `deploy` stop if there is no Flink key, so the app key is never put
in job SQL.

`check`, `deploy`, `start`, `stop`, `update-auth` and `status` never prompt, so the same commands work
interactively and in CI. For CI, run
`npm ci && npm run flink:jobs -- deploy && npm run flink:jobs -- status` with
the settings above, and fail the pipeline unless all three jobs report
`RUNNING`.

Jobs are deployed in **application mode**: each has its own JobManager and
TaskManager pods, so allow capacity for three. A failed deploy prints the root
cause from the job's events.

**If something fails**

| Situation | What to do |
|---|---|
| The key was stored successfully | Don't enter it again or rerun `npm ci` |
| You fixed a setting, permission or engine problem | Use `status` and update or execute the existing job in CSA. For the catalog renewal setting, use `update-auth` as above. `deploy` leaves running jobs alone and refuses to replace other existing jobs |
| `store` says the file already exists | The key is already stored; continue with deploy |
| `Set AWC_TOKEN_URL, AWC_CLIENT_ID and AWC_CLIENT_SECRET` | Set the token URL in `.env` and provide the app key (step 3) |
| `No Flink runtime key` | Run `npm run flink:key -- store` |
| `No resolvable bootstrap urls` | The cluster can't resolve Kafka: [check private DNS](#check-private-dns-for-kafka-before-deploying) |
| `Timed out waiting for a node assignment` | The name resolves but Kafka isn't reachable from the pods: ask the platform owner to check the listener's ingress route |
| `ClassNotFoundException` for a Kafka class | Custom class names must start with `org.apache.flink.kafka.shaded.` |

**5. Verify**

Run `npm run flink:jobs -- status` again after a minute or two. Accept the
deployment only when:

- `detection`, `payments` and `alerts` all show `RUNNING`;
- each shows `checkpoints completed` above 0, rising between runs, with no new
  failures;
- after publishing batches
  ([section 13](#13-test-each-integration-and-run-the-demo)), the Flink job UI
  shows records in and out, alerts reach the alerts topic, and
  `npm run lakehouse:setup -- --verify` shows rows in `payment_events` and
  `mule_alerts`.

If deployment fails, see [section 10](#10-troubleshooting-and-operational-limits).

**6. Clean up**

```bash
npm run flink:jobs -- delete    # stops and removes all three jobs
npm run flink:key -- revoke     # revokes the stored key and removes the file
```

Delete the jobs first, because their SQL contains the key. If `revoke` fails,
revoke `axon-mule-flink-demo` under **My Profile → Access keys**, then delete
`data/private-flink-runtime.json`.

**The three jobs**

| Job | SQL | Consumer group |
|---|---|---|
| `axon_mule_detection` | `flink-detection.sql` | `axon-flink-detection-v1` |
| `axon_mule_payments_lakehouse` | `flink-lakehouse.sql` | `axon-flink-lakehouse-v1` |
| `axon_mule_alerts_lakehouse` | `flink-alerts-lakehouse.sql` | `axon-flink-lakehouse-v1` |

The command uses the SSB project `ffffffff` (`ssb_default`), which must be your
active project in the SQL console. All three jobs have run on coedemoga with
completed checkpoints.

The sources start from their committed consumer-group offsets. Recreating a job
does not restore Flink checkpoint state: uncommitted records may be replayed or
in-flight window state may be lost, and a new group starts from the earliest
retained record. Jobs do not restart by themselves: run
`npm run flink:jobs -- status` before a demo. A one-minute window closes only
when a later payment arrives, so publish a second batch a minute or two after the
first to see its signals.

The alert sink is at-least-once (idempotent producers need an extra cluster
grant), so `mule_alerts` can hold identical rows. The app deduplicates by alert
ID; use `SELECT DISTINCT` in your own queries. In Live mode the Home and
Detection overview pages show the table's row, unique and repeat counts.

Set `STREAMING_API_URL` to the CSA origin shown above. A successful authenticated
project API check displays **connected**, even before jobs exist; the banner
does not count CSA as pipeline-ready until the configured detection job is
actually `RUNNING`. `STREAMING_API_TOKEN` is optional when AWC access-key auth
applies. `STREAMING_STATUS_URL` and `STREAMING_TOKEN` remain independent job
checks; a connected API is not proof of running jobs.

The SQL uses upstream SQL Client aliases `default_catalog.default_database` for
the temporary Kafka source. If CSA supplies different aliases, use the actual
catalog/database shown by its SQL console. This is a deployment compatibility
adjustment, not a reason to run against an unrelated catalog.

The templates are upstream Flink/Iceberg integration artifacts, **not live-verified
AWC exports**. Check exact connector versions and allowed properties against the
deployed engine. Install only matching approved connector/runtime packages.

Set the SQL-render inputs in `.env`. For the observed AWC OAuth listener:

```dotenv
KAFKA_SASL_MECHANISM=oauthbearer
KAFKA_FLINK_SASL_MECHANISM=
```

The renderer generates the uppercase OAUTHBEARER mechanism, login callback,
token endpoint, token validator and client-credential JAAS from `AWC_*`. The
Flink Kafka connector relocates Kafka, so class names start with
`org.apache.flink.kafka.shaded.`. Kafka 4 also requires the token URL on an
allow-list; the renderer sets that JVM property to `AWC_TOKEN_URL` only, which
takes effect in application mode. Login has succeeded from inside a Flink pod;
consuming from Kafka is not yet verified. For a separately configured SCRAM
listener instead:

```dotenv
KAFKA_FLINK_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_JAAS_CONFIG='org.apache.flink.kafka.shaded.org.apache.kafka.common.security.scram.ScramLoginModule required username="<service-user>" password="<service-password>";'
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
The access key used for the observed admin setup has broad platform roles: do
not submit it in persisted CSA job SQL. Set `FLINK_CLIENT_ID` and
`FLINK_CLIENT_SECRET` to a separate identity and `npm run render:awc` uses it
for both jobs instead of the app's key. Grant that identity only the topic, group
and table access the jobs need. An access key is bound to the user who creates it
(see the [archived lab](archive/AWC_KAFKA_LAB.md#kafka-client-configuration) for
the API call), so a new key made by an administrator is revocable but not
least-privileged. Verify the deployment's supported secret-storage and renewal
mechanism before submitting. Neither safe credential storage nor the connector
runtime compatibility has yet been verified for these jobs. If Kafka rejects the
token endpoint as not allowed, add the JVM option the lab uses:
`-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=<AWC_TOKEN_URL>`.

1. Register the Harmony REST Iceberg catalog using the `CREATE CATALOG` statement
   in `flink-lakehouse.sql`. This uses Iceberg OAuth client credentials and
   vended S3 credentials; verify compatibility and renewal beyond one hour.
   The deployed Flink catalog alias is `axon`, independent of the Trino alias.
2. Submit `generated/lakehouse.sql` in Trino, after step 4's catalog is ready.
3. Run `generated/governance.sql` in the Flink session with that Iceberg catalog.
   It records owner, synthetic classification and the declared ingestion lineage.
   These are deployment-supplied metadata, not auto-discovered lineage.
   Keep undeployed stages labeled planned until records have traversed the jobs.
4. Submit **three long-running SQL jobs** (`flink:jobs -- deploy` does this):
   `flink-detection.sql`, `flink-lakehouse.sql` and `flink-alerts-lakehouse.sql`.
5. Confirm the jobs are RUNNING, checkpoints complete and records reach the tables.
   Set `STREAMING_STATUS_URL` to the actual Flink REST
   `/jobs/<detection-job-id>` endpoint returning `{"state":"RUNNING",...}`.
   The Streaming SQL Console UI URL itself does not satisfy this contract.

For API-driven setup, start from the deployed version's API Explorer/client
contract rather than guessing a job payload. Authenticated read-only
`GET /api/v2/projects` and `GET /api/v2/ddl/connectors` were verified at the
observed Streaming SQL Console origin. They showed existing projects and
registered Kafka/Iceberg connectors; **registration does not prove runtime
classpath compatibility**. At the latest check, no use-case jobs had been
submitted. This repository does not claim a native AWC job-import manifest.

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
6. Restart and analyze a real stream alert. Inspect the returned provider; the
   query ID is app-generated, so confirm execution in PuppyGraph's query log.
   Native query errors stop drafting, **never switch to dummy**. What changes in
   the app and how to demo it: [section 14](#14-optional-add-ons-puppygraph-and-the-agent-studio-case-agent).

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

The app calls a deployed Agent Studio agent directly; no bridge is needed. The
agent source is checked in at
[`integrations/agent-studio/case-drafter`](../integrations/agent-studio/case-drafter):
`AGENTS.md` (instructions) and `config.json` (no built-in tools, no MCP servers,
4 steps at most). It cannot query systems, approve cases or change accounts.

**Before you start:** the network or VPN that reaches your Agent Studio cluster
must be connected (without it every call times out), `.env` needs the AWC access
key from section 2, and you need permission to publish and deploy agents.

**Data handling:** the only model that worked in the observed environment is the
AI Gateway's Bedrock route, which is **external to the cluster**. Send it
synthetic data only, unless your organization approves it for banking evidence.

### 7.1 Publish and deploy

```bash
# .env
AGENT_STUDIO_ARTIFACTS_URL=https://registry.<agent-studio-domain>
AGENT_STUDIO_FACTORY_URL=https://api.<agent-studio-domain>
```

```bash
npm run agent -- publish                 # prints the artifact ID and archive sha256
npm run agent -- deploy <artifact-id>    # prints the deployment ID
npm run agent -- status                  # wait for phase Ready, replicas 2/2
npm run agent -- events <deployment-id>  # if it does not become ready
```

`publish` creates the artifact in your own `user` scope and bumps the version if
it exists. `deploy` creates a session-mode deployment (2 replicas observed,
2 concurrent conversations, 15-minute idle timeout). Set `AGENT_SCOPE` or
`AGENT_MODEL_GRANT` only if your instance needs other values.

### 7.2 Connect the app

`status` prints the deployment's `endpoints.agentUi`. Open
`<agentUi>/api/models` while signed in and copy a model ID.

```bash
# .env
AGENT_CHAT_URL=https://ui-aw-<deployment-id>.<agent-studio-domain>   # no path
AGENT_CHAT_MODEL=<model ID from /api/models>
```

```bash
npm run test:draft   # must print: PASS  Agent Studio agent
```

The test sends synthetic fixture evidence and saves nothing. Restart the app,
then draft a case: it is labelled **Agent Studio agent** and records the model
and run ID that Agent Studio reported.

For each draft the app creates a conversation (`POST /api/sessions`), runs one
turn (`POST /api/agents/bundle/run`), reads the reply and usage, and deletes the
conversation so it does not count against the concurrency limit. The evidence
sent has at most 60 payments. If the run fails, no case is created and the app
does not fall back to another model.

| Error | Cause and fix |
|---|---|
| `request failed or timed out` | Connect the VPN or network; a run must finish within 150 seconds |
| `model_required` | Set `AGENT_CHAT_MODEL`; the deployment has no default model |
| `agent_session_limit_reached` | Two conversations are open, for example in the agent's chat UI. Delete them or wait for the idle timeout |
| HTTP 401/403 | The access key's identity may not use this deployment |

### 7.3 Remove it

```bash
npm run agent -- delete <deployment-id>
```

Clear `AGENT_CHAT_URL` to stop using it. The published artifact stays in the
registry until you delete its version there.

### 7.4 What was run in the observed environment

Executed on January 1, 2027 with synthetic data, using the commands above:

| Item | Value |
|---|---|
| Artifact | `axon-mule-case-drafter` 1.0.0, ID `932773c1-bd94-4c21-8a28-6c45f1a7a89a` |
| Deployment | `dep-669d8ab0647f49ec`, Ready, replicas 2/2 |
| `npm run test:draft` | `PASS  Agent Studio agent` in 31.7 s; 13 synthetic payments, 6 cycles from the `dummy` graph |
| Model reported | `openai:bedrock-maui` (AI Gateway route) |
| Run ID | `47abefcd-23b1-43e8-8ab6-df1768543992.813d8cd171124d92a654d0fd9961945a` |
| Cleanup | The session list was empty after the run |
| Web app draft (`POST /api/cases/draft`) | HTTP 201 in 46.5 s through Agent Studio; 65 payments from Iceberg snapshot `1722346196701386970`; case left unapproved |

Not verified: the same steps in the Studio UI, and the self-hosted
`axon-mule-caii` model, whose Studio connection test fails authentication.

This cluster's hostname is reachable only over VPN from the operator machine.
Without it the draft fails with a connection timeout.

### 7.5 Draft with AI Inference instead

Set `AI_INFERENCE_URL` to the running model endpoint's OpenAI base URL (console →
AI Gateway and Inference → endpoint; ends in `/openai/v1`) and
`AI_INFERENCE_MODEL` to its model ID, then restart. AWC automatic auth is used
unless `AI_INFERENCE_TOKEN` is set. This applies only when `AGENT_DRAFT_URL` and
`AGENT_CHAT_URL` are empty. The app sends the alert, up to 60 evidence payments, governance metadata
and graph result, and labels the case **Cloudera AI Inference (direct model call,
not an Agent Studio agent)**. Use only an endpoint approved for the data.

To see which models the account can call, use the inference engine's
`GET /api/v1/deployments` and `GET /api/v1/ai-gateway/endpoints`.

`AGENT_STUDIO_REGISTRY_URL` (the LLM endpoint-management origin, without
`/api/v1/llm-endpoints`) only drives a status check: **registry connected** means
the API answered, not that an agent or model works.

### 7.6 Custom adapter (optional)

Use `AGENT_DRAFT_URL` only if your agent sits behind your own HTTPS service; it
takes precedence over `AGENT_CHAT_URL`. Use AWC automatic bearer auth, or
`AGENT_TOKEN` if the service needs its own token. The app-defined adapter receives `POST` JSON `{instruction, evidence}`. Evidence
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

From the repository root (omit the first line if already in `mule-ring-demo`):

```bash
cd mule-ring-demo
npm ci
npm test
npm run check
npm run build
npm start
```

Open `http://127.0.0.1:4310`. In **AWC services**, refresh and inspect each
status (it also re-checks by itself if you reopen the tab after a minute). `configured` does not mean `verified`; job RUNNING does not prove records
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
**Do you need the app access token?** No, for the normal local run: leave
`APP_API_TOKEN` empty and the **AWC services** tab says "not needed". It is a
password you choose for this app server (for example `openssl rand -hex 32`),
required only when the app is reachable by others. When it is set, **AWC
services** shows a field at the top; data does not load until each user enters
it. It is not an AWC credential. All AWC credentials remain server-side. The
token stays in browser memory and is lost on reload.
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
   re-runs core graph enrichment, then calls the Agent Studio agent if
   `AGENT_DRAFT_URL` or `AGENT_CHAT_URL` is set, otherwise AI Inference. The
   case records which.
8. Inspect the brief and expandable evidence. Enter a review rationale and
   approve. The reviewer comes from server configuration, not an editable client
   request field. Approval records reviewer, time and rationale; it does not
   freeze an account or file a regulatory report.
9. Restart the app and confirm cases/approvals persist in `DATA_DIR`.

Record evidence: deployment IDs/versions, Flink job/checkpoint IDs, topic offsets,
event IDs, Harmony qualified name, graph provider/query ID and agent invocation
ID. Redact secrets and customer/personal information from all screenshots.

## 10. Troubleshooting and operational limits

### What each status means and what to do

The **AWC services** tab shows the same guidance beside every service.

| Status | Meaning | Your action |
|---|---|---|
| verified | An authenticated check passed at the last refresh | None |
| connected | The service answers, but its part of the use case is not proven. For Streaming Analytics, the detection job is not running or could not be read | Streams Messaging: none, publish a batch. Streaming Analytics: create the Flink access key and deploy the jobs (section 5) |
| registry connected | Agent Studio lists models, but no case agent has drafted a case | Optional while AI Inference drafts: deploy the agent and set `AGENT_CHAT_URL` (section 7) |
| configured | Settings are present but not yet used successfully | Run the step once, for example draft a case or analyze linked accounts |
| blocked | The check failed | Fix settings, access or Ranger policy, then **Refresh data**. Kafka reconnects by itself after a short interruption |
| not configured | Required settings are missing | Fill them in `.env` and restart the app (section 2) |
| stand-in | A labelled local substitute runs instead of the engine | Optional: deploy PuppyGraph (section 6) |
| sample | Sample mode; nothing live is checked | Switch to **Live AWC** |

| Symptom | Action |
|---|---|
| Sign-in HTML or 302 from API | Use the actual API URL and server-side AWC credentials; an SSO page is not JSON success |
| Token exchange 400/401/403/503 | Check exact contract, access-key validity, Ranger policy, endpoint and service state; no JWT fallback unless selected |
| Kafka blocked | Check broker listener routing, CA, mechanism and topic/group ACLs; the app retries automatically (restart only after changing `.env`) |
| Kafka error 29 despite valid OAuth | Ask the Ranger/Kafka administrator for scoped Create/Describe and producer/consumer/group permissions; authentication alone does not grant authorization |
| No alert despite published events | Inspect job failure, late events, minute boundary split, watermark progress and idle partitions. A one-minute window closes only when later events arrive, so publish a second batch |
| A Flink job is `STOPPED` with `ClusterAuthorizationException` | Its Kafka producer is idempotent, which needs a cluster grant. Update the existing detection SQL in CSA to match `flink-detection.sql`, then execute it after reviewing state recovery |
| CSA UI shows a job as Failed, but it keeps processing | See [CSA shows a job as Failed while it is running](#csa-shows-failed). Do not press run on it |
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

## 11. Add data, tables, dimensions and visualizations

### Preserve the original Axon model

The original [Branch Performance Dashboard export](https://github.com/cloudera/End2EndLabs/blob/main/Project-Axon/AWC/CDV/visuals_1792760060935_glue.json)
and [dashboard import instructions](https://github.com/cloudera/End2EndLabs/blob/main/Project-Axon/AWC/README.md#step-10-import-the-dashboards)
cover General Analysis, Department Wise Analysis and Callcenter-Summary.
Their branch/customer/feedback/call metrics are useful BI references, but they
are not mule-account labels. One existing transaction visual measures average
days between transaction and due dates; this demo's payment contract has no due
date, so it must not fabricate that statistic. Branch-level joins can multiply
transaction rows; validate grain before reusing a count or sum.

The Mule workbench adopts presentation variety without copying incompatible
facts: donut/pie channel share, horizontal channel bars, event-time count
histogram, line/area/column USD volume, heatmap/stacked/table channel counts,
and the directed account graph. Its extra facts are distinct source/destination
accounts, distinct directed pairs and mean payment amount. These are computed
from the selected source, not a joined branch table, a risk model or all-time
bank totals. Changing presentation never fetches new data.

### Onboard another synthetic payment source

1. Retain the required event fields in section 3, unique stable event IDs, UTC
   ISO event time, real source/destination relationships, positive USD amounts
   and `synthetic=true`. The current app deliberately rejects real customer
   data and unsupported currencies. Do not remove those guards as a shortcut.
2. Use a new versioned topic/table for a breaking contract, for example
   `axon.payments.v2` and `payment_events_v2`. Obtain scoped Kafka and
   Harmony/Ranger permissions before publishing. Do not reset the existing
   production/demo group or overwrite the original Axon Glue tables.
3. Configure `KAFKA_PAYMENTS_TOPIC`, a distinct stable `KAFKA_GROUP_ID`,
   `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_PAYMENTS_TABLE` and the matching
   `HARMONY_WAREHOUSE`. Keep independent detection and Iceberg-sink groups.
4. Render and review the SQL privately. Create the new namespace/table/views in
   Lakehouse, then register the matching Harmony catalog and submit updated CSA
   jobs. For an incompatible schema, migrate through a new table and explicitly
   switch readers; do not silently reinterpret old records.
5. Confirm topic acknowledgment/consumption, event-time alerts, successful
   checkpoints, queryable rows and graph identity mappings before switching the
   app. Compare distinct event IDs: raw Iceberg replay may contain duplicates.
6. Preserve source/graph/agent provenance and pending human approval. A case
   remains a screening brief, not proof of guilt.

### Change the contract coherently

| Change | Files / systems that must stay consistent |
|---|---|
| Add a payment field | `server/domain.js` strict Zod schema, `src/types.ts`, synthetic generator/sample fixtures, both Flink source schemas, sink SELECT/table DDL, Trino evidence projection and focused tests |
| Add channel/currency | Validation and TypeScript unions, SQL predicates, analytics buckets/colors/legends, table filters/export and all source fixtures; multi-currency amounts require conversion policy, not blind summation |
| Add detection rule | `integrations/flink-detection.sql`, alert schema/type, threshold documentation, sample reference detector and boundary/window tests; distinguish signals from graph evidence |
| Add graph attributes | Governed graph views, Marketplace vertex/edge mapping, `server/graph.js` queries/result validation and evidence limits |
| Add metric / visual | Pure source aggregation in `src/analytics.ts`, accessible rendering/tooltips in `src/PaymentTrends.tsx` or the appropriate component, no-data behavior and conservation/grain tests |
| Change agent runtime | Actual deployment request/response mapping, auth, model/invocation provenance and failure tests; no template fallback in Live |
| Add real banking data | Separate privacy/security review, identity/RBAC, retention/audit/encryption and production storage; this synthetic demo is not production-ready AML software |

Test a small synthetic fixture first, including repeated counterparties, reversed
edges, duplicate IDs, empty sources and an event-time boundary. Run:

```bash
npm test
npm run check
npm run build
```

In the browser, verify Live/Sample isolation, graph provenance, exports, keyboard
and hover help, desktop/mobile layout and explicit failure states. Navigate
between all menu options and return to the table: source records and its view
state should persist without a document reload or an upstream query.
The five-second background `/api/state` poll reads the local consumed-event
cache, not Trino. **Refresh data** is the deliberate resync: it reloads records,
re-runs the graph shown against the evidence source and checks services again.
Without the button, service status is rechecked when a tab is opened, or the
browser tab is returned to, and the last check is over 30 minutes old (1 minute
on **AWC services**). There is no background health polling.
Green status indicates a passed check with its recorded time, not proof of
streaming ingestion or indefinite availability.

Attribution in the app, metadata and these docs reads **Created by Partner SE
Team** and **Kuldeep Sahu and CoE Team**. It identifies the team; it is not
technical copy protection and does not change existing repository licensing.

## 12. Ranger cross-check for every component

Apache Ranger is not deployed as a service of its own: in AWC it is part of the
**Unified Data Fabric** service blueprint engine.

Check every row before a demo, **even when a policy already exists**. An existing
policy may name another user, miss an access type or be disabled. Never widen a
shared policy to fix this demo; add a scoped one.

| Component | Identity that needs access | Required access | How to prove it |
|---|---|---|---|
| Kafka topics `axon.payments.v1`, `axon.mule-alerts.v1` (policy `axon-mule-demo-topics`) | App identity and Flink identity | create, describe, publish, consume | Publish from the app and see the events consumed |
| Kafka groups `axon-mule-workbench`, `axon-flink-detection-v1`, `axon-flink-lakehouse-v1` (policy `axon-mule-demo-groups`) | App identity (workbench), Flink identity (the other two) | describe, consume | Consumer starts without `GROUP_AUTHORIZATION_FAILED` |
| Harmony Catalog `harmonycatalog`, namespace `axon_fraud` | Setup user, Flink identity, app identity | Setup: create namespace, table, view. Flink: table data write on `payment_events`, `mule_alerts`. App: read metadata and data | `npm run lakehouse:setup -- --verify`, then the AWC tab status |
| Lakehouse Engine (Trino) catalog `harmonycatalog` | App identity | select on the three tables and two views, **insert** on `case_decisions` | Approve one live case; it must say it was written to Iceberg |
| Warehouse storage (S3 or Object Store) | Whatever identity Harmony and Flink use for files | read, write under the warehouse path | Checkpoints succeed and snapshots appear |
| Streaming Analytics | Deployment user and Flink access key | create, run and stop jobs in the project | `npm run flink:jobs -- status` |
| Agent Studio or AI Inference endpoint | App identity | invoke the model or agent | `npm run test:draft` |
| PuppyGraph (when installed) | PuppyGraph's data source user | select on `graph_accounts`, `graph_payments` | Run a query in PuppyGraph |

To cross-check in the Ranger UI (link in the app's AWC tab):

1. Open the Kafka service, search for each policy name above and confirm it is
   enabled, lists the **actual** user of your access key and has the access types
   shown. Also search by topic name for other allow or deny policies.
2. Open the Harmony Catalog and Trino services your deployment uses (service
   names differ between environments) and repeat for the catalog, namespace and
   tables.
3. Open **Audit**, filter by your user and look for denied requests after a test
   run. An empty denied list after a successful test is the best evidence.

The bank branch analytics use case has its own policies; see the README on the
`axon-banking-workbench` and `main` branches.

## 13. Test each integration and run the demo

Test from the bottom up, so a failure points at one service:

| Step | Command or action | Expected result |
|---|---|---|
| Configuration | `npm test && npm run check && npm run build` | All tests pass |
| Trino and Harmony | `npm run lakehouse:setup -- --verify` | Row counts and Iceberg snapshot IDs |
| AI Inference | `npm run test:draft` | `PASS`, model ID, invocation ID and duration |
| Kafka | Start the app, **Live AWC**, generate and publish a batch | Events appear in the AWC stream |
| Flink | `npm run flink:jobs -- status` | Three jobs RUNNING with completed checkpoints |
| Status page | **AWC services** tab, **Refresh data** | Each service states what was checked |

`npm run test:draft` sends synthetic fixture evidence through the app's drafting
code. It publishes and saves nothing, so it is safe to repeat. A 401 or 403 means
the identity cannot invoke the endpoint; a timeout usually means the model
endpoint is scaled down.

**Demo script (about 10 minutes)**

1. Open the **AWC services** tab. Walk through the pipeline and say which parts
   are live, which are stand-ins and which are not deployed.
2. On **Detection overview**, generate a batch and publish it. Publish a second
   batch a minute later so Flink's event-time watermark advances.
3. Show the payment trends, **Money in and out**, **Who pays whom**, amount over
   time and alerts by rule.
4. Select an alert, **Analyze linked accounts**, and point at the graph provider
   label. It reads `dummy` until PuppyGraph is installed.
5. Draft the case, open the evidence, and approve with a note.
6. In the Lakehouse Engine query editor show `case_decisions` and, for the
   evidence as it was, `FOR VERSION AS OF <snapshot_id>` (section 4 and
   [integrations/README.md](../integrations/README.md)).

If Flink is not deployed, say so: the app then has no live alerts. Use **Sample
demo** to show the workflow, and do not present its signals as live results.

**Optional settings.** `AGENT_STUDIO_UI_URL` and `RANGER_UI_URL` only add links
to the AWC tab.

**After the demo**

```bash
npm run flink:jobs -- stop
npm run flink:key -- revoke   # revokes only the stored Flink key
```

Stop the app. Leave shared topics, tables and policies unless the platform owner
asks you to remove them.

## 14. Optional add-ons: PuppyGraph and the Agent Studio case agent

The demo runs end to end without either one. Add them separately and verify each
before adding the next. The Agent Studio agent has drafted a brief through
`npm run test:draft` ([section 7](#7-deploy-the-agent-studio-case-agent)). **The
native PuppyGraph Gremlin query is still untested**; automated checks cover only
the validation of graph results from the optional HTTP bridge, using a
substitute endpoint.

| | Without | With it integrated |
|---|---|---|
| Ring detection on a selected alert | Local stand-in over the Lakehouse payments, labelled `dummy` | PuppyGraph Gremlin queries, labelled `puppygraph` |
| Case draft | AI Inference called directly ("not an Agent Studio agent") | Your Agent Studio deployment, labelled `Agent Studio agent` |
| Kafka, Flink, Harmony, Lakehouse, approval, Iceberg writes | Unchanged | Unchanged |
| Sample demo mode | Stand-in graph and template draft | Unchanged: it never calls either service |
| Staged (unpublished) batch preview | Stand-in | Stand-in: the engine does not hold unsent payments |

### 14.1 PuppyGraph

**What you need**

- PuppyGraph deployed from AWC Marketplace, with its Gremlin endpoint reachable
  over `wss://` from the app host, and a PuppyGraph username and password. These
  are separate from the AWC access key.
- A source connection that reads `graph_accounts` and `graph_payments`
  (created by `npm run lakehouse:setup`), and Ranger read access for that
  identity.
- If PuppyGraph uses a private CA, set `NODE_EXTRA_CA_CERTS` to the CA file
  before starting the app. TLS verification is not switched off.

**Connect it**

1. Load the schema mapping in [section 6](#6-puppygraph-is-core-dummy-now-marketplace-engine-later)
   and confirm a known synthetic loop in the PuppyGraph query UI.
2. Set in `.env`, then restart:

```bash
GRAPH_PROVIDER=puppygraph
PUPPYGRAPH_GREMLIN_URL=wss://<puppygraph-host>/gremlin
PUPPYGRAPH_USERNAME=<user>
PUPPYGRAPH_PASSWORD=<password>
PUPPYGRAPH_UI_URL=https://<puppygraph-host>   # optional, adds a console link
```

`GRAPH_PROVIDER` is the switch. Setting only the URL keeps the stand-in.

**What changes**

- AWC services tab: PuppyGraph goes from **stand-in** to **configured**. It does
  not turn "verified", because the status check runs no graph query.
- **Analyze linked accounts** and every new draft show provider `puppygraph` and
  a `gremlin-…` query ID. The app generates that ID to tag the result; to prove
  the query ran, look at PuppyGraph's own query log.
- Queries are limited to the event IDs the app read from Lakehouse, so
  PuppyGraph must see the same rows. If it caches or imports data, refresh it
  after new payments arrive.
- The app rejects cycles or accounts that the Lakehouse payments do not support.
- If PuppyGraph is down or the query fails, analysis and drafting stop with an
  error. There is no fallback to the stand-in.
- Cases drafted earlier keep their `dummy` evidence.

**Demo with it:** select an alert, click **Analyze linked accounts**, point to
`puppygraph`, run the same ring in the PuppyGraph query UI, then draft the case
and open its graph evidence.

**Switch back:** set `GRAPH_PROVIDER=dummy` and restart.

### 14.2 Agent Studio case agent

**Set it up:** follow [section 7](#7-deploy-the-agent-studio-case-agent) to
publish, deploy and connect the agent.

**What changes**

- New drafts go to your agent instead of AI Inference, and are labelled
  **Drafted by Agent Studio agent** with the model and run ID that Agent Studio
  reported. AI Inference settings can stay; drafting does not use them while
  `AGENT_CHAT_URL` is set.
- The agent receives at most 60 evidence payments.
- AWC services tab: Agent Studio shows **configured**. That does not prove the
  agent works; a saved draft does.
- If the agent fails, no case is created. There is no automatic fallback to AI
  Inference.
- Approval is unchanged: a person still reviews and approves. Older cases keep
  their original drafter.

**Demo with it:** draft the selected alert, point to the drafter label and run
ID, then approve. A run takes about 30 seconds.

**Switch back:** clear `AGENT_CHAT_URL` and restart.

## References

- [Project Axon AWC baseline](https://github.com/cloudera/End2EndLabs/tree/main/Project-Axon/AWC)
- [AWC access keys and tokens](https://docs.cloudera.com/cloudera-anywhere-cloud/2.0/apps-and-ai/topics/awc-access-keys-api-tokens-overview.html)
- [Environment API Explorer: token exchange](https://console.awc.coedemoga.clouderapartners.click/docs/#awc-auth/tag/access-keys/POST/api/v1/auth/access-keys/token)
- [Iceberg Flink configuration](https://iceberg.apache.org/docs/latest/flink-configuration/)
- [Trino REST catalog configuration](https://trino.io/docs/current/object-storage/metastores.html#rest-catalog)
- [PuppyGraph Gremlin drivers](https://docs.puppygraph.com/querying/querying-using-gremlin/)
- [PuppyGraph Trino connection](https://docs.puppygraph.com/connecting/connecting-to-trino/)
