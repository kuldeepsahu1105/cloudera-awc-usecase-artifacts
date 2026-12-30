-- Render with npm run render:awc after configuring .env.
-- Submit as a Streaming Analytics SQL job; requires Kafka + JSON connectors.
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '10s';

CREATE TEMPORARY TABLE payments (
  event_id STRING,
  event_time STRING,
  source_account_id STRING,
  destination_account_id STRING,
  amount DOUBLE,
  currency STRING,
  channel STRING,
  synthetic BOOLEAN,
  event_ts AS TO_TIMESTAMP(event_time, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '${KAFKA_PAYMENTS_TOPIC}',
  'properties.bootstrap.servers' = '${KAFKA_BROKERS}',
  'properties.group.id' = 'axon-flink-detection-v1',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = '${KAFKA_FLINK_SASL_MECHANISM}',
  'properties.sasl.jaas.config' = '${KAFKA_JAAS_CONFIG}',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
);

CREATE TEMPORARY TABLE alerts (
  alert_id STRING,
  account_id STRING,
  rule STRING,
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
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = '${KAFKA_FLINK_SASL_MECHANISM}',
  'properties.sasl.jaas.config' = '${KAFKA_JAAS_CONFIG}',
  'format' = 'json',
  'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO alerts
SELECT
  MD5(CONCAT(source_account_id, ':FAN_OUT:', CAST(window_end AS STRING))),
  source_account_id, 'FAN_OUT', CAST(window_start AS STRING), CAST(window_end AS STRING),
  COUNT(*), COUNT(DISTINCT destination_account_id), SUM(amount),
  CASE WHEN SUM(amount) >= 25000 THEN 'high' ELSE 'medium' END, TRUE
FROM TABLE(TUMBLE(TABLE payments, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
WHERE synthetic = TRUE AND currency = 'USD' AND amount > 0
GROUP BY source_account_id, window_start, window_end
HAVING COUNT(DISTINCT destination_account_id) >= 3 AND SUM(amount) >= 10000
UNION ALL
SELECT
  MD5(CONCAT(destination_account_id, ':FAN_IN:', CAST(window_end AS STRING))),
  destination_account_id, 'FAN_IN', CAST(window_start AS STRING), CAST(window_end AS STRING),
  COUNT(*), COUNT(DISTINCT source_account_id), SUM(amount),
  CASE WHEN SUM(amount) >= 25000 THEN 'high' ELSE 'medium' END, TRUE
FROM TABLE(TUMBLE(TABLE payments, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
WHERE synthetic = TRUE AND currency = 'USD' AND amount > 0
GROUP BY destination_account_id, window_start, window_end
HAVING COUNT(DISTINCT source_account_id) >= 3 AND SUM(amount) >= 10000;
