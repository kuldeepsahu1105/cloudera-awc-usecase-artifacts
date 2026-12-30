# Project Axon: mule-account ring intelligence

A BI-style investigator workbench for this flow:

**Synthetic payments → Streams Messaging → Streaming Analytics signals → governed
Lakehouse evidence → PuppyGraph ring enrichment → Agent Studio case draft →
investigator approval.**

PuppyGraph is a **core analysis stage**, not just a visualization. Every case
draft requires graph enrichment. The installed default is an explicitly labeled
local dummy, as authorized until PuppyGraph is deployed from AWC Marketplace.
Set `GRAPH_PROVIDER=puppygraph` to use the native Gremlin adapter after deployment.
There is **no dummy fallback** for Kafka, Flink, Harmony, Trino or Agent Studio.

## Run locally

Requires Node.js 24+.

```bash
cd mule-ring-demo
cp .env.example .env
# Configure .env locally. Never commit secrets.
npm ci
npm run build
npm start
```

Open <http://127.0.0.1:4310>. Click **Generate batch** for 24 **unsent synthetic**
payment events, charts, dummy cycle enrichment and the interactive data table.
Search, filtering, sorting, page size, pagination and selection affect only the
view, never source records or which batch is published. The graph displays at
most 12 accounts; the analysis is bounded separately.
Use **Collapse pane / Expand left pane** to switch navigation density; narrow
screens begin collapsed and can open the full pane on demand.

Without AWC credentials, event staging and the authorized dummy graph work, but
publishing, stream detection and AI drafting remain unavailable. Missing access
is shown in **AWC connections**, not disguised as a live demo.

**[Complete AWC setup, engine/blueprint integration and run guide](docs/AWC_SETUP.md)**

**[Implementation and verified/unverified integration status](docs/IMPLEMENTATION.md)**

Automatic AWC access-key exchange and server-side token renewal are the default.
JWT is an explicitly selected alternative. All startup/integration inputs come
from `.env` or injected environment variables; there are no startup prompts.
The browser never receives AWC credentials or bearer tokens.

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
