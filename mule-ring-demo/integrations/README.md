# Integration artifacts: every script, query and command

Every component the mule-ring demo runs on AWC, with the file that defines it and
the command that applies it. Run commands from `mule-ring-demo/` with `.env`
filled in. Secrets are never stored in these files.

## Commands

| Command | What it does |
|---|---|
| `npm run lakehouse:setup` | Creates the schema, the three Iceberg tables and two graph views through Lakehouse Engine, then prints row counts and Iceberg snapshot IDs. Idempotent. |
| `npm run lakehouse:setup -- --verify` | Only reads the row counts and latest snapshot IDs. |
| `npm run render:awc` | Renders the SQL templates with your settings into the ignored `generated/` folder. The output contains credentials. |
| `npm run flink:key -- store` | Saves a dedicated Flink access key (created in the AWC console) from a hidden prompt. |
| `npm run flink:key -- list` / `revoke` | Lists keys (names only) or revokes the stored Flink key. |
| `npm run flink:jobs -- deploy` | Creates and starts missing Flink jobs; leaves running jobs alone and refuses to replace other existing jobs. Add `detection`, `payments` or `alerts` to limit it. |
| `npm run flink:jobs -- update-auth` | Updates the catalog renewal setting on stopped payments and alerts jobs in place and executes them, preserving job IDs and configuration. It does not automatically restore state. |
| `npm run flink:jobs -- start` | Runs the saved SQL of stopped jobs under the same job ID; leaves running jobs alone. |
| `npm run flink:jobs -- status` | Reports job state and checkpoints, and says when the [CSA UI shows a different state](../docs/AWC_SETUP.md#csa-shows-failed). |
| `npm run flink:jobs -- stop` / `delete` | Stops jobs without a savepoint, cancelling in Flink if CSA's stop has no effect, or stops and deletes them with their stored SQL. |
| `npm run test:draft` | Sends a test case to the configured AI Inference endpoint and checks the draft. |

## Streams Messaging (Kafka)

| Topic | Producer | Consumers |
|---|---|---|
| `axon.payments.v1` | web app | `axon-flink-detection-v1`, `axon-flink-lakehouse-v1` |
| `axon.mule-alerts.v1` | Flink detection job | web app, `axon-flink-lakehouse-v1` |

Topic creation and the Ranger policies (`axon-mule-demo-topics`,
`axon-mule-demo-groups`) are in
[AWC_SETUP.md, section 3](../docs/AWC_SETUP.md).

## Streaming Analytics (Flink SQL)

| Job name | SQL | Result |
|---|---|---|
| `axon_mule_detection` | [flink-detection.sql](flink-detection.sql) | Window rules over payments, writes alerts to Kafka |
| `axon_mule_payments_lakehouse` | [flink-lakehouse.sql](flink-lakehouse.sql) | Payments into Iceberg `payment_events` |
| `axon_mule_alerts_lakehouse` | [flink-alerts-lakehouse.sql](flink-alerts-lakehouse.sql) | Alerts into Iceberg `mule_alerts` |

Deployment code: [flink-jobs.js](../scripts/flink-jobs.js). Job names live in
[server/flink.js](../server/flink.js).

## Harmony Catalog and Lakehouse Engine (Iceberg)

[lakehouse.sql](lakehouse.sql) creates, in `harmonycatalog.axon_fraud`:

| Object | Kind | Written by |
|---|---|---|
| `payment_events` | Iceberg v2 table | Flink payments job |
| `mule_alerts` | Iceberg v2 table | Flink alerts job |
| `case_decisions` | Iceberg v2 table | web app, on investigator approval |
| `graph_payments`, `graph_accounts` | Trino views | read by the app and PuppyGraph |

Useful checks in the Lakehouse Engine query editor:

```sql
SHOW TABLES FROM harmonycatalog.axon_fraud;
SELECT DISTINCT * FROM harmonycatalog.axon_fraud.mule_alerts ORDER BY window_end DESC LIMIT 20;
SELECT * FROM harmonycatalog.axon_fraud.case_decisions ORDER BY decided_at DESC;
SELECT CAST(snapshot_id AS VARCHAR), committed_at, operation
  FROM harmonycatalog.axon_fraud."payment_events$snapshots" ORDER BY committed_at DESC;
-- Iceberg time travel: the evidence exactly as it was at a given snapshot
SELECT * FROM harmonycatalog.axon_fraud.payment_events FOR VERSION AS OF <snapshot_id>;
```

Catalog registration template:
[trino-axon.properties.example](trino-axon.properties.example). Table owner,
classification and lineage metadata: [governance.sql](governance.sql). Metadata
is descriptive; access control is Ranger's job.

## PuppyGraph

PuppyGraph is not installed on this AWC yet, so the app uses a labelled local
stand-in. The vertex and edge mapping over `graph_accounts` and `graph_payments`
is in [AWC_SETUP.md, section 6](../docs/AWC_SETUP.md). The Gremlin queries are
`cycleQuery` and `neighborsQuery` in [server/graph.js](../server/graph.js).

Both PuppyGraph and the case agent are optional. What each needs, what changes
and how the demo works with or without them is in
[AWC_SETUP.md, section 14](../docs/AWC_SETUP.md#14-optional-add-ons-puppygraph-and-the-agent-studio-case-agent).

## Agent Studio and AI Inference

| Artifact | Purpose |
|---|---|
| [agent-studio/case-drafter](agent-studio/case-drafter) | Agent source: instructions and config |
| [case-agent.js](../scripts/case-agent.js) | `npm run agent -- publish`, `deploy`, `status`, `events`, `delete` |
| [agent-studio.js](../server/agent-studio.js) | How the app runs one agent turn and deletes the conversation |
| [test-draft.js](../scripts/test-draft.js) | `npm run test:draft`, a draft from synthetic evidence that saves nothing |
| [agent-instructions.txt](agent-instructions.txt) | Instructions for the AI Inference and custom adapter routes |

Steps, cleanup and the observed run are in
[AWC_SETUP.md, section 7](../docs/AWC_SETUP.md#7-deploy-the-agent-studio-case-agent).

## Spark

The mule-ring demo runs no Spark job. The original Axon bank analytics pipeline
on the `main` branch uses Cloudera Data Engineering Spark.
