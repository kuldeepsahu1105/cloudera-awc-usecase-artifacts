-- Third job: copy Flink alerts into an Iceberg table through Harmony Catalog,
-- so investigators and dashboards can query them with Trino.
SET 'execution.checkpointing.interval' = '10s';
${FLINK_JVM_SETTINGS}

CREATE CATALOG axon WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = '${HARMONY_URL}',
  'warehouse' = '${HARMONY_WAREHOUSE}',
  'oauth2-server-uri' = '${AWC_TOKEN_URL}',
  'credential' = '${FLINK_CREDENTIAL}',
  'token-exchange-enabled' = '${FLINK_ICEBERG_TOKEN_EXCHANGE}',
  'header.X-Iceberg-Access-Delegation' = 'vended-credentials',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'
);

CREATE TEMPORARY TABLE alerts_source (
  alert_id STRING,
  account_id STRING,
  `rule` STRING,
  window_start STRING,
  window_end STRING,
  payment_count BIGINT,
  counterparty_count BIGINT,
  total_amount DOUBLE,
  severity STRING,
  synthetic BOOLEAN
) WITH (
  'connector' = 'kafka',
  'topic' = '${KAFKA_ALERTS_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BROKERS}',
  'properties.group.id' = 'axon-flink-lakehouse-v1',
  ${KAFKA_SECURITY_PROPERTIES}
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
);

INSERT INTO axon.${TRINO_SCHEMA}.mule_alerts
SELECT alert_id, account_id, `rule`, window_start, window_end,
  payment_count, counterparty_count, total_amount, severity, synthetic
FROM alerts_source
WHERE synthetic = TRUE;
