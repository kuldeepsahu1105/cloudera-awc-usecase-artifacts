# Project Axon: mule-account ring intelligence

**Created by Partner SE Team**

Kuldeep Sahu and CoE Team

A BI-style investigator workbench for this flow:

**Synthetic payments → Streams Messaging → Streaming Analytics signals → governed
Lakehouse evidence → PuppyGraph ring enrichment → Agent Studio case draft →
investigator approval.**

**End outcome:** an evidence-backed investigation case file that a person has
reviewed and approved. See [outcome and business value](docs/BUSINESS_VALUE.md).

PuppyGraph is a **core analysis stage**, not just a visualization. Every case
draft requires graph enrichment. The installed default is an explicitly labeled
local dummy, as authorized until PuppyGraph is deployed from AWC Marketplace.
Set `GRAPH_PROVIDER=puppygraph` to use the native Gremlin adapter after deployment.
PuppyGraph and the Agent Studio case agent are optional for the demo; see
[what each needs and changes](docs/AWC_SETUP.md#14-optional-add-ons-puppygraph-and-the-agent-studio-case-agent).
**Live AWC is the default** and has no dummy fallback for Kafka, Flink, Harmony,
Trino or Agent Studio. Explicit **Sample demo** mode is a separate, local
walkthrough with sample payments/signals, dummy graph and a clearly labeled
deterministic case template (not AI output).

## Run locally

Requires Node.js 24+.

```bash
cd mule-ring-demo &&
[ -f .env ] || cp .env.example .env
# Configure .env locally. Never commit secrets. The app key may instead go in
# the owner-only data/private-awc-runtime.json (see docs/AWC_SETUP.md).
npm ci
npm run build
npm start
```

Open <http://127.0.0.1:4310>. Live mode opens by default. Click **Generate batch** for 24 **unsent synthetic**
payment events, charts, dummy cycle enrichment and the interactive data table.
Search, filtering, sorting, page size, pagination and selection affect only the
view, never source records or which batch is published. The graph displays at
most 12 accounts; the analysis is bounded separately.
Use **Collapse pane / Expand left pane** to switch navigation density; narrow
screens begin collapsed and can open the full pane on demand.

Without AWC credentials, **Live AWC** publishing, detection and AI drafting remain
unavailable. Select **Sample demo** explicitly for a complete local walkthrough:
inspect sample payments/signals, analyze links, create a sample draft, then approve
it. Three sample case tickets (two approved, one awaiting review) are pre-filled.
Sample state is persisted separately under `DATA_DIR/sample/`; switching back
to Live never shows sample cases or counts. There is no automatic failover.

Export the filtered table as CSV, or download a case and its evidence as JSON.
Exports preserve mode provenance and never modify source records.

The app opens on **Home**, a plain-language page for presenters: the use case,
the data flow, how to demo it and a link to every tab.

Detection overview includes source-level channel bars, **Donut/Pie** share,
event-time counts, **Line/Area/Column** volume, and **Heatmap/Stacked/Table**
channel activity. Distinct accounts, directed payment links and mean payment
amount are computed from the same selected source. These aggregate
the selected source before table filters; no forecast or simulated live metrics
are shown. It also charts money in and out by account, a sender-to-receiver
matrix, amount against time and alerts by rule and severity. Payment events is a
separate ledger explorer with its own heading.
Navigation, chart values, graph accounts and publish controls have visible
hover/focus help; Escape dismisses tooltips, and tapping accounts pins details.

**[Complete AWC setup, engine/blueprint integration and run guide](docs/AWC_SETUP.md)**
(includes the [Ranger cross-check](docs/AWC_SETUP.md#12-ranger-cross-check-for-every-component)
and [integration tests and demo script](docs/AWC_SETUP.md#13-test-each-integration-and-run-the-demo))

**[Scripts, queries and commands](integrations/README.md)**

**[Implementation and verified/unverified integration status](docs/IMPLEMENTATION.md)**

**Archive (reference only, not part of this demo):**
[AWC Kafka lab — connecting baggage risk monitor](docs/archive/AWC_KAFKA_LAB.md),
with access-key, Kafka client, Spark, Iceberg and Data Visualization steps.

The in-app setup guide renders headings, tables, code examples and the architecture
flow, with section navigation, Markdown download and protected downloads of the
integration templates. It is not a raw Markdown text pane.

Automatic AWC access-key exchange and server-side token renewal are the default.
JWT is an explicitly selected alternative. All startup/integration inputs come
from `.env` or injected environment variables; there are no startup prompts.
The browser never receives AWC credentials or bearer tokens.

### Live integration checkpoint

AWC access-key exchange, authenticated Trino/Harmony table checks and Kafka
TLS/OAUTHBEARER authentication have been verified against the configured AWC.
Two dedicated Kafka topics and scoped Ranger policies were created; one batch of
24 synthetic events was published and consumed by the live app. After the private
DNS fix
([runbook](docs/AWC_SETUP.md#check-private-dns-for-kafka-before-deploying)),
the three CSA streaming jobs ran: published events reached `payment_events`,
detection raised fan-in and fan-out alerts, and those reached `mule_alerts`.
A case draft then read that evidence from a pinned Iceberg snapshot, and an
investigator approval was written to `case_decisions` in an earlier test.
**Still not integrated:** the graph is a labelled stand-in for PuppyGraph.
A case agent is deployed in Agent Studio and `npm run test:draft` drafted a
brief through it from synthetic evidence, using the AI Gateway's external
Bedrock route ([guide section 7](docs/AWC_SETUP.md#7-deploy-the-agent-studio-case-agent)).
Without `AGENT_CHAT_URL`, drafts call `AI_INFERENCE_URL` directly and are
labeled as such.

To deploy the streaming jobs, follow
[Create the Flink access key and deploy the jobs](docs/AWC_SETUP.md#create-the-flink-access-key-and-deploy-the-jobs).
In short, once `.env` and the app key are set up, run from `mule-ring-demo`:

```bash
npm run flink:key -- store      # once: the Flink runtime key, hidden prompts
npm run flink:jobs -- deploy && npm run flink:jobs -- status
```

The npm banner is not success: check for `RUNNING`, rising checkpoints and
actual input and output. If the CSA UI shows `FAILED` for a job that `status`
reports as `RUNNING`, see
[CSA shows a job as Failed while it is running](docs/AWC_SETUP.md#csa-shows-failed).

See the runbook for administrator actions and both manual and environment-driven
setup. Sample mode remains a separate working walkthrough, not proof of AWC flow.

The open tab is kept across a page refresh in session storage (the tab name only).
A new browser tab opens on the overview.

Menu changes reuse the existing workspace; they do not reload the document or
query AWC. A five-second background poll reads only the local consumed-event
cache. Chart switches also require no network request. **Refresh data**
reloads payments, alerts, cases and the graph shown, rechecks upstream services
and reports the sync time, without discarding unsent staging or your review note.
Service status is also rechecked when you open a tab, or return to the browser
tab, and the last check is over 30 minutes old (1 minute on **AWC services**).
Green Trino status means its evidence-table check passed, with the check time
available on hover/focus.

## Development

```bash
npm test
npm run check
npm run build
# Optional UI hot reload, in a second terminal while npm start runs:
npm run dev:ui
```

The backend serves the production build. Hot reload uses Vite on port 5173 and
proxies `/api` to port 4310. Restart the backend after `.env` changes.

This is a single-process synthetic-data demo, not a production AML platform.
Case records and consumed events persist in ignored `data/workbench.json`.
See the runbook for identity, retention, storage, scale and deployment limits.
Team attribution is visible in the persistent header and page footer, including
on mobile and with navigation collapsed. It identifies the team; it does not
prevent copying or change the repository's existing licensing.
