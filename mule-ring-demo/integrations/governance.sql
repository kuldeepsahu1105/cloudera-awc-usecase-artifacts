-- Run in a Flink SQL session after registering the axon Iceberg catalog.
-- These metadata properties do NOT replace Ranger access policies.
ALTER TABLE axon.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE} SET (
  'owner' = '${DEMO_DATA_OWNER}',
  'classification' = 'synthetic,financial-demo',
  'axon.lineage' = '["Streams Messaging:${KAFKA_PAYMENTS_TOPIC}","Streaming Analytics:axon-lakehouse-v1","Harmony Catalog:${HARMONY_WAREHOUSE}","Lakehouse Engine:${TRINO_CATALOG}.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE}"]'
);
