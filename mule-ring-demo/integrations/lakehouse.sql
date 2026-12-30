-- Run in Lakehouse Engine (Trino) after creating the axon Harmony REST catalog.
-- A dedicated use-case namespace; do not overwrite existing Axon Glue tables.
CREATE SCHEMA IF NOT EXISTS ${TRINO_CATALOG}.${TRINO_SCHEMA};

CREATE TABLE IF NOT EXISTS ${TRINO_CATALOG}.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE} (
  event_id VARCHAR,
  event_time VARCHAR,
  source_account_id VARCHAR,
  destination_account_id VARCHAR,
  amount DOUBLE,
  currency VARCHAR,
  channel VARCHAR,
  synthetic BOOLEAN
)
WITH (format = 'PARQUET', format_version = 2);

-- Iceberg table properties are set through the Flink Iceberg catalog after
-- the table exists. See governance.sql.
-- PuppyGraph maps the following deduplicated relational views to its graph.
CREATE OR REPLACE VIEW ${TRINO_CATALOG}.${TRINO_SCHEMA}.graph_payments AS
SELECT event_id, max(event_time) AS event_time,
  max(source_account_id) AS source_account_id,
  max(destination_account_id) AS destination_account_id,
  max(amount) AS amount, max(currency) AS currency
FROM ${TRINO_CATALOG}.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE}
WHERE synthetic = TRUE
GROUP BY event_id;

CREATE OR REPLACE VIEW ${TRINO_CATALOG}.${TRINO_SCHEMA}.graph_accounts AS
SELECT source_account_id AS account_id FROM ${TRINO_CATALOG}.${TRINO_SCHEMA}.graph_payments
UNION
SELECT destination_account_id AS account_id FROM ${TRINO_CATALOG}.${TRINO_SCHEMA}.graph_payments;

SELECT count(*) AS payment_count FROM ${TRINO_CATALOG}.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE};
