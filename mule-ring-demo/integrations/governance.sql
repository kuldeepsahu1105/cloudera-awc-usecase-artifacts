-- Run in a Flink SQL session after registering the axon Iceberg catalog.
-- These metadata properties do NOT replace Ranger access policies.
ALTER TABLE axon.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE} SET (
  'owner' = '${DEMO_DATA_OWNER}',
  'classification' = 'synthetic,financial-demo',
  -- Before the stream runs. Once flink:jobs status shows RUNNING, set
  -- 'observed-running' and drop the "Planned" prefixes (docs/AWC_SETUP.md section 4).
  'axon.source.status' = 'awaiting-stream-deployment',
  'axon.lineage' = '["Planned (not deployed): Streams Messaging:${KAFKA_PAYMENTS_TOPIC}","Planned (not deployed): Streaming Analytics:axon_mule_payments_lakehouse","Harmony Catalog:${HARMONY_WAREHOUSE}","Lakehouse Engine:${TRINO_CATALOG}.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE}"]'
);
