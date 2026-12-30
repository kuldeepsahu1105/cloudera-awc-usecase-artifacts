# Implementation and integration truth

## Application

React/TypeScript and Vite provide the BI workbench. Express serves the built UI
and same-origin API. KafkaJS publishes and consumes; the Gremlin client connects
to native PuppyGraph when explicitly enabled. Runtime inputs are `.env` /
environment variables; secrets are never compiled into client bundles.

| Module | Responsibility |
|---|---|
| `server/auth.js` | Default AWC access-key token exchange, single-flight cache and proactive refresh; explicit JWT alternative |
| `server/services.js` | Kafka producer/consumer, bounded Trino queries, native Harmony Iceberg metadata, Flink status and agent adapter |
| `server/graph.js` | Core graph-provider interface, authorized dummy cycle traversal, native TLS Gremlin and optional HTTP bridge |
| `server/app.js` | API validation, app-token authentication, synthetic staging, orchestration, case drafting and approval |
| `server/store.js` | Serialized atomic file persistence, event/alert deduplication and guarded draft→approved transition |
| `server/sample.js` | Explicit opt-in local payment/screening/metadata/template services; separate persistent store and no live-service calls |
| `src/Tooltip.tsx` | Viewport-bounded portal help on hover, focus and touch; Escape dismissal and hoverable content, outside sidebar/SVG clipping |
| `src/analytics.ts`, `src/PaymentTrends.tsx` | Source-level volume share, time-bucket USD trend and channel/time count heatmap, with conserved counts/volume and explicit empty states |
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

Not verified live: Kafka bootstrap/auth, submitted Flink jobs, provisioned Harmony
catalog/table, current Trino health/storage, native PuppyGraph deployment and a
deployed case agent. The coordinating session found zero deployed agents.
This session's console probe reached Knox sign-in. No access keys were available
to perform live exchange. The runbook gives the remaining setup steps and
explicit API/connector compatibility checks rather than inventing deployment
success or a native AWC blueprint export.

Native Harmony REST and AWC token contracts were inspected in the environment's
API docs by the coordinating session. Kafka, Trino, Iceberg and Gremlin adapters
use their documented protocols. The **agent HTTP adapter** and optional **graph
HTTP bridge** are app-defined normalization contracts; their platform-specific
deployment is still required. Native Gremlin needs no graph HTTP bridge.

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
