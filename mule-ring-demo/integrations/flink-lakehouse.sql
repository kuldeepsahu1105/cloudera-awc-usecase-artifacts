-- Submit as a second SQL job, independent of detection.
-- Requires version-matched Iceberg Flink runtime and S3 IO dependencies.
SET 'execution.checkpointing.interval' = '10s';

CREATE CATALOG axon WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = '${HARMONY_URL}',
  'warehouse' = '${HARMONY_WAREHOUSE}',
  'oauth2-server-uri' = '${AWC_TOKEN_URL}',
  'credential' = '${AWC_CLIENT_ID}:${AWC_CLIENT_SECRET}',
  'header.X-Iceberg-Access-Delegation' = 'vended-credentials',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'
);

CREATE TEMPORARY TABLE default_catalog.default_database.payments_source (
  event_id STRING,
  event_time STRING,
  source_account_id STRING,
  destination_account_id STRING,
  amount DOUBLE,
  currency STRING,
  channel STRING,
  synthetic BOOLEAN
) WITH (
  'connector' = 'kafka',
  'topic' = '${KAFKA_PAYMENTS_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BROKERS}',
  'properties.group.id' = 'axon-flink-lakehouse-v1',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = '${KAFKA_FLINK_SASL_MECHANISM}',
  'properties.sasl.jaas.config' = '${KAFKA_JAAS_CONFIG}',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
);

INSERT INTO axon.${TRINO_SCHEMA}.${TRINO_PAYMENTS_TABLE}
SELECT event_id, event_time, source_account_id, destination_account_id,
  amount, currency, channel, synthetic
FROM default_catalog.default_database.payments_source
WHERE synthetic = TRUE AND currency = 'USD' AND amount > 0;
