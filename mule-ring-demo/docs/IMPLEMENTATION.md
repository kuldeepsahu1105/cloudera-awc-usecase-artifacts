# Implementation and integration truth

**Created by Partner SE Team**

Kuldeep Sahu and CoE Team

## Application

React/TypeScript and Vite provide the BI workbench. Express serves the built UI
and same-origin API. KafkaJS publishes and consumes; the Gremlin client connects
to native PuppyGraph when explicitly enabled. Runtime inputs are `.env` /
environment variables; secrets are never compiled into client bundles.

| Module | Responsibility |
|---|---|
| `server/auth.js` | Default AWC access-key token exchange, single-flight cache and proactive refresh; explicit JWT alternative |
| `server/services.js` | Kafka producer/consumer with shared renewable AWC OAuth or explicit SCRAM/PLAIN, bounded Trino queries, native Harmony Iceberg metadata, Flink status and agent adapter |
| `server/graph.js` | Core graph-provider interface, authorized dummy cycle traversal, native TLS Gremlin and optional HTTP bridge |
| `server/app.js` | API validation, app-token authentication, synthetic staging, orchestration, case drafting and approval |
| `server/store.js` | Serialized atomic file persistence, event/alert deduplication and guarded draft→approved transition |
| `server/sample.js` | Explicit opt-in local payment/screening/metadata/template services; separate persistent store and no live-service calls |
| `src/Tooltip.tsx` | Viewport-bounded portal help on hover, focus and touch; Escape dismissal and hoverable content, outside sidebar/SVG clipping |
| `src/analytics.ts`, `src/PaymentTrends.tsx` | Donut/pie, line/area/column, heatmap/stacked/table presentations; distinct accounts/links and mean amount; conserved source counts/volume and explicit empty states |
| `src/PaymentsTable.tsx`, `src/table.ts` | View-only search/filter/sort/select/pagination; no source mutation API |
| `src/Graph.tsx` | Bounded visualization and account inspection, explicitly separate from analysis results |
| `src/Runbook.tsx`, `src/guide.ts` | Formatted Markdown/GFM documentation, architecture flow, section links and template downloads; raw HTML is not executed |
| `integrations/` | Flink jobs, Trino catalog/table/views, governance properties and case-agent instructions |

API: `GET /api/state`, `GET /api/health`, `GET /api/guide`, `GET /api/artifacts/:name`,
`POST /api/payments/preview`, `POST /api/payments/publish`,
`POST /api/graph/preview`, `GET /api/alerts/:id/graph`,
`POST /api/cases/draft`, `POST /api/cases/:id/approve`.
The app API token (if configured) protects all API routes. Cross-origin API
requests are refused. Remote binds require that token. Case approval uses the
server-configured reviewer and an explicit rationale; it is a single-investigator
demo identity, not individual enterprise identity.

Case drafting is ordered: find a consumed alert → query governed Lakehouse
neighborhood and Harmony metadata → core graph analysis → real agent invocation →
persist draft. Failure at any step stops creation. Approval cannot be requested
by the agent, and repeat approval is a conflict.

## What is and is not implemented

Implemented: runnable app, real protocol adapters, synthetic producer, core dummy
graph plus native Gremlin switch, persistent case/approval flow and deployment
artifacts. Automated tests use controlled substitutes for external systems to
exercise the orchestration; they are not live AWC evidence.

Live checks on December 30, 2026 verified access-key exchange, deployed-engine
discovery, Kafka TLS/OAUTHBEARER authentication (three brokers), authenticated
Trino queries and native Harmony management/config/load/update operations.
The existing `harmonycatalog` warehouse is reused. Dedicated namespace
`axon_fraud`, empty Iceberg v2 `payment_events`, and `graph_accounts` /
`graph_payments` views were created without changing the existing Glue pipeline.
The app's own Harmony and Lakehouse health checks passed.

The workload originally received Kafka `TOPIC_AUTHORIZATION_FAILED` (29).
Scoped Ranger policies now grant the workload access to the two exact demo topics
and three consumer groups; both topics were created and a batch of 24 synthetic
events was published to and consumed from live Kafka. No payments were directly
inserted into Trino or substituted from Sample mode. On January 1, 2027, after the
private DNS records were added, the three CSA jobs (detection, payment ingestion,
alert ingestion) ran with completed checkpoints and produced alerts and Iceberg
rows. A user-scoped `axon-mule-caii` model entry was
registered in Agent Studio without a stored secret; its connection test fails
authentication, and no case agent has been deployed. Separately, AWC AI Gateway
and Inference reports `axon-model-endpoint` and
`maui-bedrock` running; an authenticated synthetic prompt to the former returned
a model response and invocation ID. That is not an Agent Studio case-agent
invocation. Agent Studio model authentication, case-agent deployment and a
verified invocation adapter are still needed before end-to-end
live flow can be accepted. PuppyGraph remains the authorized dummy,
not an installed Marketplace engine. Planned CSM/CSA lineage is explicitly
marked not deployed; metadata properties are not Ranger policies.

Native Harmony REST and AWC token contracts were inspected in the environment's
API docs by the coordinating session. Kafka, Trino, Iceberg and Gremlin adapters
use their documented protocols. The **agent HTTP adapter** and optional **graph
HTTP bridge** are app-defined normalization contracts; their platform-specific
deployment is still required. Native Gremlin needs no graph HTTP bridge.

UI navigation and chart presentation changes do not request new AWC data.
The frontend retains the payment workspace and polls only its local cache every
five seconds; source/mode changes remain explicit. Connection checks are
separate, timestamped actions. Team attribution is displayed in the app and
author metadata; no licensing or anti-copy enforcement is added.

## Detection and evidence limits

Flink fan-in/fan-out is a candidate screen, not proof of a ring. Core graph
analysis seeks 2–5-hop structural cycles and neighbors in a two-hop Lakehouse
neighborhood, capped at the latest 500 records and 20 cycles. This evidence is not
an exhaustive alert-window reconstruction and does not infer temporal ordering,
common ownership, beneficial ownership, device identity or criminal intent.
The case prompt includes these limitations. A positive dummy graph result is
never labeled a native PuppyGraph query.

The UI shows no made-up **live** service metrics. Empty real streams remain empty;
staging charts are explicitly marked unsent synthetic. Counts of real events
reflect a bounded app cache. Graph drawing is capped at 12 accounts independently
of the saved analysis. Table operations never change payment data.

Live is the default. Explicit Sample demo mode is an isolated local walkthrough,
not an availability fallback. Its signals come from a reference detector and its
case narrative is a labeled deterministic template, not an AI result. Every case
records `data_mode`; mode-specific API context prevents cross-mode reads/approval.
Payment CSV exports identify mode/source, and case JSON retains the evidence
snapshot and provenance. Sample fixtures are not passed to live adapters.

See [AWC_SETUP.md](AWC_SETUP.md) for engine provisioning, secure configuration,
deployment, operational limits and the full demo acceptance procedure.
