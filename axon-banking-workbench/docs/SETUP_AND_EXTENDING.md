# Banking Analytics: setup, integration and extension guide

**Created by Partner SE Team - Kuldeep Sahu and CoE Team.**

This guide covers running the web app, connecting it to Project Axon data on AWC, checking the integration and adding datasets or visualizations. It requires no private configuration from the original demo. Use your own authorized endpoints and credentials. For workflow semantics and attribution/licensing, see the [app README](../README.md).

## Choose your starting point

| Goal | Required services | Start here |
| --- | --- | --- |
| Offline UI demonstration | Git, Python 3 and the app's Python packages | Checkout and sample quick start |
| Live banking exploration | AWC console, Lakehouse Engine, accessible `glue` tables and a read-authorized identity | Configure live access |
| Build the upstream use case | Generator, DataFlow, object storage, Glue and Lakehouse Engine | Prepare the data pipeline |
| Add a dataset or visual | Existing app checkout plus a tested data contract | Extend tables and workflows |

Node.js is needed only for JavaScript tests and syntax checks, not for running the app. The app is plain Python HTTP plus browser JavaScript/CSS; there is no npm build or separate frontend service.

## Architecture and boundaries

```mermaid
flowchart LR
    Generator[Project Axon generator] --> DataFlow[DataFlow ingestion]
    DataFlow --> Storage[Object storage / Parquet]
    Storage --> Trino[Lakehouse Engine / Trino]
    Glue[Glue table metadata] --> Trino
    Console[AWC access-key token API] --> Python[Local Python app]
    Trino --> Python
    Python --> Browser[Banking Analytics browser UI]
    Trino --> CDV[Separate CDV dashboards]
```

The Python process holds credentials and tokens; browsers send workflow/filter requests, never SQL or access keys. The app does not deploy AWC services, ingest records, create tables or change CDV dashboards. Workflow views only query existing tables; the only writes are the [optional actions](#optional-actions), which are off by default. CDV is a separate client: its filters and refresh state are not synchronized with this app.

Spark summaries, Airflow scheduling and AI Visual are optional upstream capabilities documented in the repository; they are not required for these five web-app workflows. This banking app does not call an AI agent or detect mule rings. Cross-app integration would require a verified account-ID crosswalk and a permission contract.

## Checkout and sample quick start

```bash
git clone --branch axon-banking-workbench \
  https://github.com/kuldeepsahu1105/cloudera-awc-usecase-artifacts.git
cd cloudera-awc-usecase-artifacts/axon-banking-workbench
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
AXON_DATA_SOURCE=sample PORT=8080 python app.py
```

Open <http://127.0.0.1:8080/>. Keep that terminal running; Ctrl+C stops it. On Windows, activate with `.venv\Scripts\activate` and set environment variables using the shell's syntax. The sample data contains a few illustrative records, not a full banking simulation. Branch service includes example requests represented as feedback records, not tracked tickets. It is explicitly labeled and never used automatically to mask live failures.

Check the sample endpoint in another terminal:

```bash
curl --fail --silent --show-error \
  'http://127.0.0.1:8080/api/workflow?workflow=transactions&source=sample' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["source"], d["total"])'
```

Expected output is `sample 2` for the bundled transaction fixtures. If the port is occupied, choose another `PORT` and change the browser/curl URLs accordingly.

## Prepare the data pipeline

All pipeline definitions and dashboard exports are included in the repository. Follow the [step-by-step pipeline guide](../../README.md#5-step-by-step-setup) for service-specific console operations, environment-specific substitutions and policies.

| Stage | Included reference or asset | Completion check |
| --- | --- | --- |
| Generate test records | [Generator setup](../../README.md#step-1-deploy-the-dummy-data-generator) | DataFlow can reach the configured generator endpoints |
| Ingest to storage | [DataFlow setup](../../README.md#step-2-ingest-with-cloudera-dataflow-into-s3), [flow JSON](../../CDF/Project-axon-banking.json) | Records arrive as correctly typed Parquet at the intended storage locations |
| Register metadata | [Glue setup](../../README.md#step-3-prepare-aws-glue), [table SQL](../../CLE/glue_catalog_database_setup.sql) | Database, columns, formats and locations match the stored files |
| Expose tables to SQL | [Lakehouse Engine setup](../../README.md#step-4-connect-cloudera-lakehouse-engine-trino-to-glue) | The authorized identity can read `glue` metadata and records |
| Optional summaries | [Spark job](../../CDE/CallCenterInteractionSummary_CDE.py), [Airflow DAG](../../CWO/Dag_job_glue.py) | Jobs run and their summary output is queryable |
| Optional BI dashboards | [CDV setup](../../README.md#step-9-connect-cloudera-data-visualization-to-trino), [dashboard export](../../CDV/visuals_1792760060935_glue.json) | Imported datasets point to the same catalog and intended tables |

Replace sample storage paths, regions and endpoints in the upstream assets for your environment before deployment. Do not blindly execute all DDL against a populated catalog. Use an isolated test namespace for new datasets and obtain approval for infrastructure or table writes.

The web-app runtime needs read access to every table used by a selected workflow, including its related-record queries. Storage and catalog access must also work for the Lakehouse Engine service. An AWC access key does not itself guarantee table permissions.

Run these read-only checks in your authorized Trino client or Data Explorer:

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM glue;
SHOW TABLES FROM glue.core_banking_db;
SHOW COLUMNS FROM glue.core_banking_db.feedback;
SELECT count(*) FROM glue.core_banking_db.feedback;
SELECT count(*) FROM glue.core_banking_db."transaction";
```

Compare actual columns with the [Glue SQL](../../CLE/glue_catalog_database_setup.sql) and `WORKFLOWS`/`DETAILS` in [workflows.py](../workflows.py). The `"transaction"` identifier is quoted intentionally.

## Configure live access

From the app directory, create a private local configuration:

```bash
cp .env.example .env
chmod 600 .env
```

Edit the placeholders using your own environment values. Do not paste access keys into shared terminals, chat, screenshots or tracked files.

| Variable | Meaning | Default or requirement |
| --- | --- | --- |
| `AXON_DATA_SOURCE` | Startup source: `trino` or `sample` | `trino` |
| `AXON_AUTH_MODE` | `access_key` or explicit `jwt` alternative | `access_key` |
| `AWC_CONSOLE_URL` | HTTPS console origin, with no path/query | Required for access-key mode |
| `AWC_CLIENT_ID`, `AWC_CLIENT_SECRET` | AWC access-key pair | Required for access-key mode |
| `TRINO_HOST` | Lakehouse Engine hostname only, without scheme/path | Required for live queries |
| `TRINO_PORT` | HTTPS endpoint port | `443` |
| `TRINO_USER` | Authorized Trino identity | Required; use least privilege |
| `TRINO_TOKEN` | Direct short-lived token | Required only in `jwt` mode |
| `AWC_CA_BUNDLE`, `TRINO_CA_BUNDLE` | Trusted CA bundle file paths | Optional; TLS verification stays enabled |
| `PORT` | Local web-app listening port | `8080` |

The `.env` file is loaded from the app directory; process environment variables take precedence. Stop a sample-mode process and start a new live-mode process:

```bash
AXON_DATA_SOURCE=trino AXON_AUTH_MODE=access_key python app.py
```

The backend exchanges the access key at the console's `/api/v1/auth/access-keys/token` endpoint. Tokens stay in memory and are refreshed before expiry. Changing `.env` or backend Python code requires a restart. Direct JWT mode does not refresh tokens automatically; use the [JWT instructions](../README.md#alternative-supply-a-jwt-directly) only when explicitly needed.

Use protected environment injection instead of `.env` when available. Never embed credentials in browser assets or URLs. Do not use another team's private runtime files as setup prerequisites.

## AWC service status and authorization

The **AWC services** navigation item shows the blueprint and app architecture, figure sources, setup summaries and links to the full guides. It inventories the generator, DataFlow, storage, Glue, Lakehouse Engine, Data Explorer, Data Engineering, Workflow Orchestrator, Data Visualization, AI Registry, AI Inference, Unified Data Fabric (Apache Ranger), the local app, token authentication and AWS IAM. Apache Ranger is a component of the Unified Data Fabric blueprint, not a standalone AWC engine. The generator and local app are applications, not AWC engines; S3, AWS Glue and IAM are external AWS services, while COS/Ozone is an alternative object store. The app displays their blueprint role and repository asset; inclusion does **not** mean your environment deployed them or that this app invokes them. The generator and ingestion pipeline are unnecessary when compatible tables already exist; Spark, orchestration, CDV and AI serve optional blueprint workloads, not this web app's queries.

The page links to the configured AWC console origin and configured HTTPS service endpoint origins; it never invents links for missing configuration or exposes URL paths, queries, credentials or bearer tokens. Endpoint origins may not be service console pages. Links are available in Sample mode as configured addresses, not as evidence of live connectivity. Only share the local app with people authorized to see those hostnames.

Select **Live Trino** and open the tab or select **Refresh connections**:

- **Verified** means an authenticated Trino read succeeded, and the card says which one: the **Lakehouse** card reads `glue.core_banking_db.customer` (succeeds even if empty); the **Glue** card lists the tables visible to the app user in Trino's `glue` catalog; the **Object storage** card confirms a customer-table data file came through an object-store scheme (`s3://`, `ofs://`, …), without showing its path. None of these verifies other tables, ingestion, CDV, AI or the whole pipeline.
- **Resources listed** means a configured API or Kafka cluster (below) returned flows, topics, jobs, DAGs, models, endpoints or policy services. Run outcomes and service health are not checked.
- **Token accepted** means a check URL with a bearer token returned HTTP 2xx and the same address refused a deliberately invalid token (401, 403 or a sign-in redirect). Sign-in works; queries, dashboards and flows were not run.
- **Reachable** means a configured HTTPS check URL returned HTTP 2xx to a GET, without that sign-in proof. This is only an HTTP response: it does not prove service identity, deployment, workload or integration. The app says whether that request used its optional bearer token; it does not send the AWC access-key secret or Trino token or cookies to these URLs, and sends the AWC token only where the `_TOKEN` is set to `awc`.
- **Not configured** means a check URL or necessary Trino connection configuration is missing, not that the service itself is absent. **Blocked** includes a failed check and its limited reason. Configure appropriate endpoints and review server logs. The check follows up to three redirects on the same HTTPS host (for example to an application's home page), never to another host; other redirects are not treated as success.
- **Sign-in required** means a check URL redirected to single sign-on, so the service itself was not checked; open it in your browser.
- **Not checked by app** is used in **Sample demo** mode, where live checks are not made, and in Live mode for the generator and AWS IAM, where no separate check is implemented. The local app card is **Verified** when it answers the request, and the sign-in card is **Verified** when the Lakehouse read succeeds. Each attempted check has a timestamp. Check again after deployment changes.

The tab explains these statuses and gives a **What you can do** step on each component card. These are suggested checks, not a diagnosis or proof that a service is broken. Optional components need attention only when used; an HTTP 2xx is never treated as proof that a workload works. In Sample mode, switching to Live Trino enables only the checks actually implemented; the generator and AWS IAM still require independent verification. Never share credentials in screenshots, logs or chat.

Optional endpoint settings are in `.env.example`: `AWC_STATUS_DATAFLOW_URL`, `AWC_STATUS_MESSAGING_URL`, `AWC_STATUS_STORAGE_URL`, `AWC_STATUS_GLUE_URL`, `AWC_STATUS_EXPLORER_URL`, `AWC_STATUS_ENGINEERING_URL`, `AWC_STATUS_ORCHESTRATOR_URL`, `AWC_STATUS_VISUALIZATION_URL`, `AWC_STATUS_REGISTRY_URL`, `AWC_STATUS_INFERENCE_URL` and `AWC_STATUS_RANGER_URL`. The last setting checks only the configured Ranger endpoint, not the entire Unified Data Fabric blueprint. Set only trusted endpoints the administrator approves for **read-only GET** checks. Each must be an HTTPS URL without user info, query or fragment; never put credentials in the URL. For a service that supports bearer authentication, its corresponding optional `_TOKEN` variable (for example `AWC_STATUS_DATAFLOW_TOKEN`) sends that token only to its own configured URL. Protect and renew these tokens yourself; a token is sent only to its own configured URL, and the app does not infer or refresh one (the value `awc` instead uses the app's own AWC token). AWC's CA bundle applies to these checks, and they do not follow redirects. An endpoint that requires another authentication method may show **Blocked** even when the service works. Do not expose a protected endpoint simply to make this indicator green. Restart the backend after changes.

### Listing flows, topics, jobs and DAGs

Service cards show two separately labelled lists. **Live resources** come from your environment. **Repository examples, not live** are parsed from this checkout (`CDF/`, `CDE/`, `CWO/`, `CLE/`, `CDV/`, `CAI/`) and do not show that anything is deployed.

The Glue and storage lists need no extra settings beyond the Trino connection. The console list needs only `AWC_CONSOLE_URL` and the app's AWC authentication: it sends `GET /api/v1/console/engine-deployments?limit=100` and shows each deployment's ID, engine type, console-reported status and endpoint hostnames. That is deployment status, not proof a service works. The others are opt-in, read-only, and do not depend on the app having any write feature.

To authenticate an opt-in list with the app's own AWC token instead of a static one, set its `_TOKEN` to `awc`. The token is then sent to that address, so use it only for your own AWC services; each service still applies its own permissions.

| Setting | Credential | Request made | Shows |
| --- | --- | --- | --- |
| `AWC_RESOURCES_DATAFLOW_URL` (ends `/nifi-api`) | `AWC_RESOURCES_DATAFLOW_TOKEN` | `GET /flow/process-groups/root` (and its only child group, if there is one) | Process groups and processor counts |
| `AWC_KAFKA_BOOTSTRAP` (`host:port`, SASL_SSL) | The app's AWC token (`OAUTHBEARER`) | Kafka metadata | Topic names this identity can see, without internal `_` topics |
| `AWC_RESOURCES_MESSAGING_URL` (Kafka REST Proxy v2-compatible base; ignored when the bootstrap is set) | `AWC_RESOURCES_MESSAGING_TOKEN` | `GET /topics` | Topic names |
| `AWC_RESOURCES_ENGINEERING_URL` (CDE jobs API, ends `/api/v1` or `/dex/api/v1`) | `AWC_RESOURCES_ENGINEERING_TOKEN` | `GET /jobs` | Job names and types |
| `AWC_RESOURCES_ORCHESTRATOR_URL` (Airflow API, ends `/api/v1` or `/api/v2`) | `AWC_RESOURCES_ORCHESTRATOR_TOKEN` | `GET /dags` | DAG IDs and paused state |
| `AWC_RESOURCES_REGISTRY_URL` (AI Registry domain) | `AWC_RESOURCES_REGISTRY_TOKEN` (workload JWT) | `GET /api/v2/models` | Registered model names (first page) |
| `AWC_RESOURCES_INFERENCE_URL` (AI Inference domain) | `AWC_RESOURCES_INFERENCE_TOKEN` (workload JWT) | `POST /api/v1alpha1/listEndpoints`, a read; namespace `AWC_RESOURCES_INFERENCE_NAMESPACE` (default `serving-default`) | Endpoint names and reported state |
| `AWC_RESOURCES_RANGER_URL` (Ranger base URL) | `AWC_RESOURCES_RANGER_TOKEN` (`awc` works where the identity is allowed), or `_USER` and `_PASSWORD` | `GET /service/public/v2/api/policy` | Policy names, their service and enabled state; users, resources and permissions are discarded |

**Kafka** needs `pip install -r requirements.txt` (adds `kafka-python`). The app sends its AWC token to the configured brokers over verified TLS, so set only your own cluster. The identity needs permission to describe topics. The Mule ring demo in this repository authenticated to a live AWC Kafka cluster this way with a different client library and identity; this app's listing has been tested with mocks only. The Banking flow export publishes to `cbs-transactions-data` and `call-center-logs`. The Banking blueprint contains no Flink job.

The console and Ranger requests follow calls the Mule ring demo in this repository made against a live AWC deployment. The other listings follow the public [NiFi](https://nifi.apache.org/nifi-docs/rest-api/index.html), Kafka REST Proxy v2, CDE Jobs, Airflow, [AI Registry](https://docs.cloudera.com/machine-learning/cloud/rest-api-reference-ai-registry/index.html), [AI Inference](https://docs.cloudera.com/machine-learning/cloud/ai-inference/topics/ml-caii-list-model-endpoints-api.html) and [Ranger](https://ranger.apache.org/apidocs/resource_PublicAPIsv2.html) APIs. In one AWC deployment using access-key authentication, this app's console, Kafka (bootstrap), Ranger, Airflow, AI Inference and CDE listings returned live results. DataFlow, AI Registry and the Kafka REST listing have been tested with mocks only. Your deployment may differ. Ask your administrator for each base URL and a read-only credential. Apart from the Kafka bootstrap, the console list and any `_TOKEN=awc` setting (listing or check URL), the AWC token is not sent to these addresses; the access-key secret and Trino token never are. If your deployment rejects the credential, or the response has a different shape, the card shows **Blocked**. At most 100 items are shown.

There is no listing for Data Explorer, Data Visualization or the external generator: no documented listing API was confirmed for them. They offer only the optional reachability check.

### Configure each service

**Find the addresses first.** Set `AWC_CONSOLE_URL`, restart, select **Live Trino** and refresh. The **AWC console (engine deployments)** card lists each engine type with its console-reported status and hostnames. A hostname is not an API base URL: add the path below. An engine that is not listed has probably not been deployed.

Put settings in `.env`, restart the server and refresh connections after every change. `awc` in a `_TOKEN` setting means "send the app's AWC token to this address".

| Service (console engine type) | Settings | Expected result | If it does not work |
| --- | --- | --- | --- |
| Kafka (`kafka-plugin`) | `AWC_KAFKA_BOOTSTRAP=<broker-host>:<port>` (the console shows the host; confirm the SASL_SSL port) | **Resources listed** | Check `pip install -r requirements.txt`, topic describe permission and the port |
| Ranger | `AWC_RESOURCES_RANGER_URL=https://<ranger-base-url>`, `AWC_RESOURCES_RANGER_TOKEN=awc` | **Resources listed** | Use a read-only `_USER` and `_PASSWORD` instead |
| AI Inference (`caii`) | `AWC_RESOURCES_INFERENCE_URL=https://<caii-host>`, `AWC_RESOURCES_INFERENCE_TOKEN=awc`, optional `AWC_RESOURCES_INFERENCE_NAMESPACE` | **Resources listed** | Check the endpoint's namespace; there can be more than one `caii` engine |
| Airflow (`cwo-engine`) | `AWC_RESOURCES_ORCHESTRATOR_URL=https://<airflow-host>/api/v2`, `AWC_RESOURCES_ORCHESTRATOR_TOKEN=awc` | **Resources listed** | A list can succeed while the console reports the engine as failed; check engine health separately |
| CDE (`cde-job-management-engine`) | `AWC_RESOURCES_ENGINEERING_URL=https://<jobs-api-host>/api/v1`, `AWC_RESOURCES_ENGINEERING_TOKEN=awc` | **Resources listed** | See the CDE note below |
| DataFlow (`cdf`) | `AWC_RESOURCES_DATAFLOW_URL=https://<flow-deployment-nifi-host>/<path>/nifi-api`, `AWC_RESOURCES_DATAFLOW_TOKEN` | **Resources listed** | Unresolved: see below |
| AI Registry | `AWC_RESOURCES_REGISTRY_URL`, `AWC_RESOURCES_REGISTRY_TOKEN` | **Resources listed** | Needs a deployed AI Registry; leave unset if the console lists none |
| Data Explorer (`cdx-engine`) | `AWC_STATUS_EXPLORER_URL=https://<cdx-host>/`, `AWC_STATUS_EXPLORER_TOKEN=awc` | **Token accepted**, or **Reachable** if a bogus token also gets through | A sign-in redirect shows **Sign-in required**; open the UI to verify |
| Data Visualization (`dataviz-plugin`) | `AWC_STATUS_VISUALIZATION_URL=https://<dataviz-host>/`, `AWC_STATUS_VISUALIZATION_TOKEN=awc` | **Token accepted**, or **Reachable** if a bogus token also gets through | A sign-in redirect shows **Sign-in required**; open the dashboard to verify |

**CDE: use `/api/v1` with the AWC token.** In the deployment tested, `/api/v1` on the jobs API host listed the jobs. The `/dex/api/v1` form, which Cloudera's [public cloud guide](https://docs.cloudera.com/data-engineering/cloud/api-access/topics/cde-api-use-access-token.html) shows, returned HTTP 200 with an HTML page instead of JSON, so the card showed **Blocked**. The `/api/v1` form is observed behaviour rather than a documented AWC contract; if your deployment differs, the server log records the status, content type and size (`Resource API returned HTTP ... not JSON`), never the body. Listing jobs does not verify job runs, and the optional [CDE run action](#optional-actions), which posts under the same base URL, has not been tried against either form.

**DataFlow: unresolved prerequisite.** The console lists the DataFlow service host, not a flow's NiFi API. Deploy the [banking flow](../../CDF/Project-axon-banking.json), open the running deployment in NiFi, and take that address with `/nifi` replaced by `/nifi-api`. Your administrator must confirm that the address accepts a bearer token. Without a deployment you can only check the service host with `AWC_STATUS_DATAFLOW_URL=https://<cdf-host>/` and `AWC_STATUS_DATAFLOW_TOKEN=awc`, which proves an HTTP response and nothing about flows.

**Status limitations.** In the deployment tested, Data Explorer redirected `/` to `/hue` and Data Visualization to `/arc/apps/` with the AWC token; the check follows these. **Token accepted** covers sign-in only, and **Reachable** only an HTTP response, so still open each UI and run your query or dashboard. Neither verifies any DataFlow flow or workload.

**Verify** each card: the status matches the table, the detail says what was read, and names match the service's own UI. To check from a terminal (statuses only):

```bash
curl -s "http://127.0.0.1:8080/api/awc-status?source=trino" |
  python3 -c 'import json,sys; [print(s["id"], "-", s["status"]) for s in json.load(sys.stdin)["services"]]'
```

### Ranger and cloud-permission cross-check

**Cross-check even existing policies** with the platform owner. Exact service names, identity mappings, policy resources, permission labels, denies and inheritance depend on the target deployment. The access-key identity must map to the intended `TRINO_USER`; console login or a token alone does not grant data access. The last documented lab successfully exercised live app workflows with access-key authentication; its exact policies and your environment's grants have **not** been independently verified by this tab.

| Scope | Principal and access to cross-check | Where / how to check |
| --- | --- | --- |
| Banking app / Lakehouse Engine | The mapped app/Trino user or approved group needs catalog/schema visibility and **SELECT/read** on every table and column used by the five workflows and related details. Use the complete [table list](../README.md#1-prepare-project-axon-on-awc), including `glue.core_banking_db."transaction"` and `glue.callcenter_data_s3.callcenter_interaction`. No app write privilege is required unless you enable the [notes action](#optional-actions). | In Ranger **Access Manager → Resource Based Policies**, select the actual Trino/Lakehouse service; inspect matching catalog/database/table/column resource policies, assigned user/groups, read permission, enabled state, denies and audit. Service definitions vary: use the installed service's actual permission names. Run the read-only workflow and details checks below as the same user; a single customer-table check is insufficient. |
| Data Visualization | Dashboard users/groups and the CDV service identities need the deployment-appropriate Data Connection, System, Dataset and Collection permissions. The reference blueprint's four policies are `connection`, `connection_2`, `dashboards`, `collections`. | In Ranger select the **Data Visualization** service and inspect each policy's principal, resources, permissions, enabled state and audit. [Blueprint step 8](../../README.md#step-8-configure-apache-ranger-policies-for-data-visualization) shows its wildcard / Select All example; do not copy broad grants blindly—scope them to approved resources and operations. Also check the CDV-to-Trino identity's table read policies above. |
| DataFlow → S3/COS | The DataFlow processor's storage identity needs the approved bucket/prefix operations needed for ingestion, including writes. | Check the processor's configured identity and actual S3 IAM/bucket policy or COS/Ozone access controls, and Ranger storage policies **only if** your deployment enforces them. Confirm generated files reach the intended prefix. |
| Lakehouse → Glue and storage | The Lakehouse connector's service identity needs Glue catalog/database/table/partition metadata reads and storage bucket/prefix listing and object reads. | Review connector identity and AWS IAM/Glue resource policies plus S3 bucket policy, or equivalent COS permissions; check Ranger catalog/table rules where enforced. Execute representative reads as the app identity. |
| Optional Spark summary job | The CDE compute node role needs the documented Glue metadata and S3 operations on the job's intended database/bucket. | Inspect the actual CDE node role and scoped policy against [`CDE/cde_node_role_policy.json`](../../CDE/cde_node_role_policy.json); the reference includes S3 read/write/delete and Glue table/partition operations, not just reads. Narrow it to approved resources and test in an isolated environment. Check Ranger rules as applicable. |
| Optional orchestration and AI Visual | The Workflow Orchestrator identity needs approved permission to invoke the configured CDE job; CDV needs an authorized connection to the deployed AI inference model. | Inspect each service's connection and role/identity grants, plus Ranger policy if that service is governed by Ranger. Verify an actual authorized job invocation or AI Visual request, not just endpoint reachability. |

Ranger policy configuration does not replace S3/COS, Glue, IAM, network or service-specific authorization. Ask an authorized administrator to make changes; this app never creates policies. Do not include credentials or personal data in validation evidence.

## Verify the integration

With the live server running, check every workflow:

```bash
python3 - <<'PY'
import json
from urllib.request import urlopen

for workflow in ("service", "customers", "transactions", "campaigns", "operations"):
    url = f"http://127.0.0.1:8080/api/workflow?workflow={workflow}&source=trino"
    with urlopen(url, timeout=120) as response:
        data = json.load(response)
        assert data["source"] == "trino"
        print(workflow, response.status, data["total"],
              "analytics errors:", list(data.get("analytics_errors", {})))
PY
```

This outputs counts, not customer records or credentials. HTTP 200 can still contain `analytics_errors`; related-record endpoints can contain `section_errors`. Check those fields rather than treating every 200 response as full integration success. Zero rows can be valid; compare source ingestion and selected filters before concluding the connection failed.

In the browser, confirm fresh live success shows green **Connected · Live Trino**, select a record in each workflow, inspect its related sections, apply a filter and use **Refresh data**. Switch to Sample and back; it must remain an explicit choice. A reused view shows green **Trino connected · *time*** for its original successful fetch, not a new connectivity check.

Live workflow, analytics and detail queries have been exercised against an AWC instance using access-key authentication. That does not verify your environment's deployment, policies or future schema changes. Do not use fixed demo counts as acceptance criteria.

## Optional actions

The **AWC services** tab has four write actions. **All are off by default**, and the app stays fully read-only until you enable one. Request shapes follow the public Trino, CDE Jobs, Airflow and NiFi APIs and are tested with mocks only: **none has been run against a live AWC deployment.** Rehearse each on a non-production target before a demo.

| Action | Effect when confirmed | Request |
| --- | --- | --- |
| Add a service note or status | Appends a row to your app-owned notes table | Trino `INSERT` |
| Run a CDE Spark job | Starts one run of an allowlisted job | `POST <jobs API>/jobs/{name}/run` |
| Trigger an Airflow workflow | Creates one run of an allowlisted DAG | `POST <Airflow API>/dags/{id}/dagRuns` |
| Start or stop a DataFlow flow | Changes every permitted component in an allowlisted process group | `PUT <NiFi API>/flow/process-groups/{id}` |

### Enable an action

1. Put a random `AXON_ACTIONS_OPERATOR_KEY` (16 or more characters, for example from `python3 -c "import secrets; print(secrets.token_urlsafe(24))"`) in `.env`.
2. Add the settings for only the actions you need, from the commented block in `.env.example`:

   | Action | Enable | Targets and connection |
   | --- | --- | --- |
   | Notes | `AXON_ACTION_NOTES_ENABLED=true` | `AXON_NOTES_TABLE`, existing Trino connection |
   | CDE | `AXON_ACTION_CDE_ENABLED=true` | `AXON_ACTION_CDE_JOBS`, `AWC_RESOURCES_ENGINEERING_URL`, `AWC_ACTIONS_ENGINEERING_TOKEN` |
   | Airflow | `AXON_ACTION_AIRFLOW_ENABLED=true` | `AXON_ACTION_AIRFLOW_DAGS`, `AWC_RESOURCES_ORCHESTRATOR_URL`, `AWC_ACTIONS_ORCHESTRATOR_TOKEN` |
   | DataFlow | `AXON_ACTION_DATAFLOW_ENABLED=true` | `AXON_ACTION_DATAFLOW_GROUPS` (process group IDs, not names), `AWC_RESOURCES_DATAFLOW_URL`, `AWC_ACTIONS_DATAFLOW_TOKEN` |

   Write tokens are separate from the read-only listing tokens. Ask your administrator for tokens limited to the allowlisted targets. Whether your deployment accepts bearer tokens on these APIs must be confirmed.
3. Restart the server with `AXON_DATA_SOURCE=trino`. Each card shows **Enabled**, or **What's needed** with the missing settings. **Enabled** means configured, not that permission was verified.
4. In the tab, enter your name and the operator key, choose a target, select **Review**, read the target and effect, then **Confirm and run on live AWC** within two minutes.

### Notes table

An administrator creates it once, in an Iceberg catalog that permits inserts. The blueprint's `glue` tables are external Parquet and are not used. Replace `<catalog>`; the app does not create anything.

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.banking_app;
CREATE TABLE <catalog>.banking_app.service_notes (
  note_id     VARCHAR,
  feedback_id INTEGER,
  status      VARCHAR,
  note        VARCHAR,
  operator    VARCHAR,
  trino_user  VARCHAR,
  created_at  TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET', format_version = 2);
```

In Ranger, grant the app's Trino identity **select** and **insert** on this table only, and keep **select** only on the source tables. The identity also needs whatever storage write access your catalog requires for this table's location. Permission names depend on the installed Ranger service. Set `AXON_NOTES_TABLE=<catalog>.banking_app.service_notes`; source-data schemas are refused.

Statuses (`Open`, `In progress`, `Resolved`) belong to the notes table. They do not change `feedback_status`, charts or filters. The last ten notes appear when you review the same request again.

### Safeguards and limits

- Targets must be on the server's allowlist (notes: an existing live feedback ID). Each confirmation works once, for exactly what was reviewed.
- Requests are accepted only from this app's page on `127.0.0.1`/`localhost`, with the operator key. Five wrong keys lock actions for five minutes. The browser does not store the key.
- The key is **not** a user login. The audit log records the name you type, unverified, and AWC/Ranger permissions apply to the server's token or Trino identity. Do not put this app behind a proxy or share it over a network; that needs real sign-in, per-user authorization and TLS.
- `axon-actions-audit.jsonl` (or `AXON_AUDIT_LOG`) gets an `attempt` line before anything is sent and an outcome line afterwards. If it cannot be written, nothing is sent. It contains note text, so protect it. It is a local file, not a tamper-proof audit; also check the services' own audit logs.
- **Accepted** means the service took the request, not that the job, DAG or flow succeeded. **Rejected** means the service refused it. **Outcome unknown** (timeouts, server errors, unexpected responses) means it may have happened: check the target before retrying.
- The app cannot cancel a run. To reverse a DataFlow change, run the opposite action after checking the flow; starting a group also starts components someone had stopped on purpose.

To turn an action off, remove its `_ENABLED` setting and restart.

## HTTP API reference

The server listens only on localhost and has no application-user authentication. This is a local API, not a public one.

| Endpoint | Purpose |
| --- | --- |
| `GET /` | Browser app; initial selected source comes from server configuration |
| `GET /api/workflow` | Filtered count, charts, analytics and a page of workflow rows |
| `GET /api/details` | Related-record sections for a selected workflow identifier |
| `GET /api/awc-status?source=trino` | Explicit, bounded service checks described above; use `source=sample` to avoid live checks |
| `GET /api/workbench` | Older aggregate endpoint; current UI uses the workflow API |
| `GET /api/actions` | Which [optional actions](#optional-actions) are configured and what is missing; no secrets |
| `POST /api/actions/preview`, `/execute` | Review, then run once; needs the operator key, same origin and `X-Axon-Action: 1` |

For `/api/workflow`, pass `workflow=service|customers|transactions|campaigns|operations`. Optional parameters:

| Parameter | Contract |
| --- | --- |
| `source` | `trino` or `sample`; omitted means the server default |
| `q` | Case-insensitive substring search, up to 120 characters |
| `status` | Exact case-insensitive match, up to 120 characters; unavailable for operations |
| `branch` | Non-negative integer of at most nine digits; service/customers/transactions/operations only |
| `from`, `to` | `YYYY-MM-DD` boundaries on the workflow's record date |
| `customer_id` | Exact numeric customer filter; customers workflow only |
| `page` | Zero-based page, 0 through 400; 25 records per page |
| `sort`, `direction` | Workflow-specific allowed sort key, and `asc` or `desc`; default `date`, `desc` |

Allowed sort keys are listed in `WORKFLOWS[workflow]["sort"]`. Duplicate query parameters and invalid supported filter values produce HTTP 400. Connection/query failures produce HTTP 503, not sample results.

Workflow responses include `source`, `rows`, `total`, `chart`, `secondary_chart`, `analytics`, `analytics_errors`, `page` and `page_size`. `analytics.trend` contains `day`/`value` pairs; `analytics.heatmap` contains `category`/`series`/`value` cells. The browser adds its own fetch timestamp and bounded in-memory cache; that timestamp is not an upstream ingestion watermark.

For `/api/details`, pass `workflow`, `source` and numeric `id`:

| Workflow | Identifier sent as `id` |
| --- | --- |
| service / customers | `customer_id` |
| transactions | `account_number` |
| campaigns | `campaignid` |
| operations | `branch_id` |

Detail identifiers currently must fit a non-negative signed 32-bit integer. Extending to string or larger identifiers requires coordinated validation, SQL and UI changes, not an unchecked cast. Responses contain `sections` and optional `section_errors`. Limits are 25 related records per section.

## Extend tables and workflows

### Onboard new data safely

1. Define the row grain, identifiers, timestamps/time zone, null handling and category meanings. Document whether records are facts, snapshots or repeated observations.
2. Add ingestion/storage/catalog definitions through the upstream pipeline, not through the web app. Validate file types, partition discovery and expected schema in a test namespace.
3. Confirm read permissions and network access with the same identity used by the app. Check counts, date ranges and join cardinalities before exposing the dataset.
4. Preserve fact rows, even when IDs repeat legitimately. Group ambiguous lookup tables or use `EXISTS` when appropriate to prevent join multiplication; do not deduplicate facts just to make counts match a dashboard.
5. Add an explicit sample fixture and label its synthetic values. Never use sample fixtures as a fallback for a failed new integration.

### Add a new read-only workflow

For example, an **account alerts** dataset could contain `alert_id`, `account_number`, `alert_date`, `alert_type`, `alert_status` and `description`. This is a proposed contract, not a deployed table or a claim that the existing data detects fraud.

| File | Required changes |
| --- | --- |
| [workflows.py](../workflows.py) | Add a fixed `WORKFLOWS` spec: source, selected columns, search, date, category, secondary category, identifier and allowed sort keys; add supported filters and `DETAILS` queries |
| [workflows.py](../workflows.py), sample functions | Add fixtures and update workflow rows, filter fields, sort mappings, category counts and detail routing |
| [app.js](../app.js) | Add `configs` and `columns`, record labels, detail facts and contextual related sections |
| [index.html](../index.html) | Add an accessible navigation button with the new `data-workflow` value |
| [test_app.py](../test_app.py) | Test filter parameterization, sample counts, related identifiers, join behavior and failure reporting |
| [test_app.js](../test_app.js) | Extend cache tests only if request identity or invalidation behavior changes |
| Docs | Record schema, permissions, grain, limits, source labels and validation evidence |

Table identifiers and sort expressions must be trusted code constants. Use `?` placeholders for user-supplied values; do not allow arbitrary SQL, table names or expressions from the browser. Adding an aggregate or detail query must preserve cursor/connection cleanup and surface errors explicitly.

### Add a metric or visual

Reuse existing aggregates for presentation-only changes, as the pie/donut and line/area switches do. Add a new server-side aggregate only when the required statistic is not present; apply the same filters before pagination and provide a sample implementation and focused test.

Use the [CDV export](../../CDV/visuals_1792760060935_glue.json) as a reference, but reproduce the dataset grain and filter semantics before comparing totals. Never average an already averaged metric without weights, sum multiple currencies as one balance, label campaign-season joined rows as distinct campaigns, or infer transfer edges from single-account transactions.

Every visualization needs readable values, descriptive labels, honest empty/error states, keyboard/touch usability and bounded category/date limits. Label omitted categories and missing dates. The app's line uses the latest 14 valid dates with records; the top-eight distributions and heatmap do not represent every category.

## Tests, releases and troubleshooting

From the app directory:

```bash
python3 -m unittest -v test_app.py test_actions.py
node --test test_app.js
node --check app.js && node --check actions.js
git diff --check
```

Python tests cover configuration, authentication behavior, parameterized filters, sample modes, join fan-out and related-record handling. JavaScript tests cover cache keys, pending request reuse, snapshot age, failure eviction and Refresh invalidation. These tests do not replace actual AWC checks.

Before a demo, check desktop/mobile layouts, navigation collapse, data-source selection, chart presentation switches, sorting/pagination and selected-record details. Returning to a workflow or browser tab refreshes a snapshot at least 30 minutes old while keeping it visible; failed refreshes are explicitly labeled. No background timer runs. The AWC service-status page likewise rechecks when returning to the browser tab after 30 minutes; entering it through navigation checks immediately. Refresh invalidates the selected workflow/source's cached lists and details. Snapshots are also discarded on page reload or least-recently-used eviction at the 40-entry limit, and no cache is written to localStorage.

Static HTML/JS/CSS updates need a browser refresh. Python, dependencies and environment changes need a backend restart. Do not run newer static assets against an old backend when API contracts or initial HTML rendering changed. Keep a known-good code revision and use normal reviewed Git changes for rollout; do not force-push over others' work.

| Symptom | Investigate |
| --- | --- |
| 400 or invalid source | Use `trino`/`sample`; ensure matching frontend/backend revisions and no unresolved HTML placeholders |
| "Unexpected response (HTTP …)" | The running server is probably older than the files it serves; restart `app.py` and reload. Also check for a proxy or a different process on that port |
| 503 on live, sample works | AWC access key/JWT, console origin, Trino hostname, TLS, table policies and server logs |
| One chart or detail section unavailable | Check `analytics_errors`/`section_errors`, queried columns and related-table permissions |
| Unexpected totals | Clear filters; check ingestion, joins, repeated fact rows and dashboard dataset grain |
| Old values after menu return | Inspect fetch time and use Refresh; do not mistake a cached snapshot for current ingestion state |
| Port already in use | Select a free `PORT`; do not terminate another app's process |

Keep logs and screenshots free of sensitive records and credentials. The current server lacks per-user authentication, authorization and production deployment hardening. Keep it on localhost; an external deployment requires an appropriate security design, TLS termination, permission isolation, secret management and privacy review. Attribution is visible branding, not DRM; the repository's existing [Apache License 2.0](../../LICENSE) remains unchanged.
