# Archive: AWC Kafka lab — Real-Time Connecting Baggage Risk Monitor

> Reference copy of a "Use Case Deployment Lab in AWC" guide, kept for later help.
> It is **not** part of the mule-ring demo and was not run or verified here.
> The sample tokens, client IDs, secrets and cluster-specific values in the
> original were replaced with placeholders. Never commit real ones.
> Replace `<userXX>` with the lab user name assigned by the instructor.

## Overview

Airlines lose millions handling misconnected luggage. Spark Structured Streaming
joins live flight delays with baggage barcode scans so ground crews can act
before a flight departs.

- `baggage_scans`: `bag_id`, `flight_id`, `scan_location`, `timestamp`
- `flight_updates`: `flight_id`, `delay_mins`, `next_flight_id`
- Flag any bag whose connection window drops below 30 minutes.

| AWC component | Role |
|---|---|
| Streams Messaging | Two simulated Kafka topics |
| Data Engineering (Spark) | PySpark stream-to-stream join with watermarking |
| Data Explorer | Creates the Iceberg table |
| Lakehouse Engine | Persists alerts and connection metrics in Iceberg |
| Data Visualization | Ground Operations dashboard |

## Task 1 — Kafka topics (Streams Messaging)

1. Streams Messaging → **Surveyor** → **Topics** → **Add Topic**.
2. Name `<userXX>-baggage_scans`, partitions 3, replication factor 1.
3. Property override `min.insync.replicas` = 1 → save → **Create Topic**.
4. Repeat for `<userXX>-flight_updates`.

### Kafka client configuration

Required Ranger permissions: topics Describe/Create/Publish/Consume/Delete;
consumer group Consume.

1. Record the domain from the console URL (`https://console.<DOMAIN>`).
2. In browser developer tools, copy the `hadoop-jwt` session cookie.
   This is a live credential: keep it in your shell only.
3. Create access-key credentials:

```bash
export DOMAIN=<your-domain>
export HADOOP_JWT=<hadoop-jwt-cookie>

curl -sk \
  -H "Cookie: hadoop-jwt=${HADOOP_JWT}" \
  -H "Content-Type: application/json" \
  -X POST "https://console.${DOMAIN}/api/v1/auth/access-keys/credentials" \
  -d '{"description": "my automation keys"}' > credentials.json
```

`-k` skips TLS verification; drop it when the console certificate is trusted.
The response holds `client_id`, `client_secret`, `principal` (the user the key is
bound to) and `issued_at`. Protect and later delete `credentials.json`.

4. Surveyor → **Clusters** → your cluster → **Client Configurations** →
   **Download All**. Extract into one directory (some paths are relative).
5. In `external.properties`, fill in the credential placeholders:

```properties
bootstrap.servers=<csm-kafka-host>:8443
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://console.<DOMAIN>/api/v1/auth/access-keys/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required ssl.truststore.location=oauth-ca.crt ssl.truststore.type=PEM;
sasl.oauthbearer.client.credentials.client.id=<CLIENT_ID>
sasl.oauthbearer.client.credentials.client.secret=<CLIENT_SECRET>
ssl.truststore.location=kafka-ca.crt
ssl.truststore.type=PEM
```

## Task 2 — Simulator Spark job (Data Engineering)

Writes simulated events to both topics every 20 seconds, mixing normal
connections (> 30 min) with HIGH (< 30 min) and CRITICAL (< 15 min) ones.

1. Create `requirements.txt`:

```text
kafka-python>=2.2.0,<3.0.0
requests
```

2. Get `simulate_aviation_events.py` from the instructor's GitHub link.
3. Data Engineering → **Resources** → **Create Resource** → *Python Environment*
   `<userXX>-aviation-kafka-env` → upload `requirements.txt` → wait for *ready*.
4. Create a *Files* resource `<userXX>-aviation-simulator-files` and upload the
   script and `oauth-ca.crt` (from the client configuration archive).
5. **Jobs & Runs** → **Create Job** `<userXX>-simulate-aviation-events`:
   application file = the script; Python environment = the one above; add
   `oauth-ca.crt` under *Files and Resources → Other File Types*; select the
   Spark compute cluster.
6. Spark configurations (broker addresses: Streams Messaging → Brokers → each
   broker's ADDRESS):

```properties
spark.kubernetes.driverEnv.KAFKA_BROKERS=<broker1>:8443,<broker2>:8443,<broker3>:8443
spark.kubernetes.driverEnv.OAUTH_CLIENT_ID=<CLIENT_ID>
spark.kubernetes.driverEnv.OAUTH_CLIENT_SECRET=<CLIENT_SECRET>
spark.kubernetes.driverEnv.OAUTH_TOKEN_URL=https://console.<DOMAIN>/api/v1/auth/access-keys/token
spark.kubernetes.driverEnv.SSL_CA_FILE=/app/mount/resources/<userXX>-aviation-simulator-files/oauth-ca.crt
spark.kubernetes.driverEnv.BAGGAGE_TOPIC=<userXX>-baggage_scans
spark.kubernetes.driverEnv.FLIGHT_TOPIC=<userXX>-flight_updates
```

7. Compute: driver 1 core / 2 GB; executor 1 core / 1 GB; max and initial
   executors 1. **Create and Run**.
8. Check **Run History** → **Logs → stdout**:

```text
[NORMAL  ] BAG-10032 | UK-815 -> UK-920 | Window: 45m
[CRITICAL] BAG-10033 | BA-142 -> AI-308 | Window: 10m
[HIGH    ] BAG-10036 | EK-500 -> 6E-771 | Window: 19m
```

Sample records:

```json
{"bag_id":"BAG-10562","inbound_flight_id":"EK-500","outbound_flight_id":"6E-771","outbound_departure_time":"2026-12-08T15:58:12Z","scan_location":"T3-BELT-4","scan_time":"2026-12-08T14:46:16Z"}
{"flight_id":"EK-500","delay_mins":12,"estimated_arrival_time":"2026-12-06T18:24:39Z","update_time":"2026-12-06T18:14:39Z"}
```

## Task 3 — Iceberg table (Data Explorer, Trino editor)

```sql
CREATE SCHEMA IF NOT EXISTS harmonycatalog.<userXX>_aviation_db;

CREATE TABLE IF NOT EXISTS harmonycatalog.<userXX>_aviation_db.at_risk_bags (
    bag_id VARCHAR,
    inbound_flight_id VARCHAR,
    outbound_flight_id VARCHAR,
    scan_location VARCHAR,
    delay_mins INTEGER,
    estimated_arrival_time TIMESTAMP(6),
    outbound_departure_time TIMESTAMP(6),
    connection_window_mins DOUBLE,
    risk_level VARCHAR,
    alert_generated_at TIMESTAMP(6)
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['day(alert_generated_at)']
);

DESCRIBE harmonycatalog.<userXX>_aviation_db.at_risk_bags;
```

## Task 4 — Structured Streaming job (Data Engineering)

`aviation_baggage_risk_monitor.py` (instructor's GitHub link) reads both topics,
watermarks late data, runs a bounded stream-stream join, flags bags with under
30 minutes to connect and writes alerts to Iceberg.

1. Upload the script into `<userXX>-aviation-simulator-files`.
2. Create job `<userXX>-aviation-baggage-risk-monitor`: no Python environment
   (built-in Kafka and Iceberg connectors); add `oauth-ca.crt`.
3. Spark configurations:

```properties
spark.driver.extraJavaOptions=-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=<OAUTH_TOKEN_URL>
spark.executor.extraJavaOptions=-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=<OAUTH_TOKEN_URL>
spark.executor.instances=2
spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3
spark.kubernetes.driverEnv.BAGGAGE_TOPIC=<userXX>-baggage_scans
spark.kubernetes.driverEnv.FLIGHT_TOPIC=<userXX>-flight_updates
spark.kubernetes.driverEnv.ICEBERG_DB=<userXX>_aviation_db
spark.kubernetes.driverEnv.CHECKPOINT_PATH=s3a://<CHECKPOINT_BUCKET>/<PATH>/checkpoints/<userXX>_baggage_risk_poc
spark.kubernetes.driverEnv.KAFKA_BROKERS=<broker1>:8443,<broker2>:8443,<broker3>:8443
spark.kubernetes.driverEnv.OAUTH_CLIENT_ID=<CLIENT_ID>
spark.kubernetes.driverEnv.OAUTH_CLIENT_SECRET=<CLIENT_SECRET>
spark.kubernetes.driverEnv.OAUTH_TOKEN_URL=https://console.<DOMAIN>/api/v1/auth/access-keys/token
spark.kubernetes.driverEnv.SSL_CA_FILE=/app/mount/resources/<userXX>-aviation-simulator-files/oauth-ca.crt
spark.sql.shuffle.partitions=4
```

4. Compute: driver 1 core / 2 GB; executor 2 cores / 4 GB; max and initial
   executors 2. **Create and Run**.
5. Check **Run History**, driver logs, and Spark UI → **Structured Streaming**
   (after ~5 minutes, input and process rates should be above zero).

```sql
SELECT COUNT(*) AS total_alerts, MAX(alert_generated_at) AS latest_alert
FROM harmonycatalog.<userXX>_aviation_db.at_risk_bags;

SELECT * FROM harmonycatalog.<userXX>_aviation_db.at_risk_bags
ORDER BY alert_generated_at DESC LIMIT 5;
```

### Alert logic

- `connection_window_mins` = outbound departure − inbound estimated arrival.
- Keep 0–30 minutes; ignore 30 or more (enough time) and negative (already
  missed).
- Under 15 minutes is `CRITICAL`; 15–30 is `HIGH`.
- Add `alert_generated_at` and write to `at_risk_bags`.

## Task 5 — Ground Ops dashboard (Data Visualization)

### Dataset

**Data** → select the warehouse connection → **New Dataset** →
`<userXX>_Ground Ops - At Risk Bags DataSet`, *From Table*, database
`harmonycatalog.<userXX>_aviation_db`, table `at_risk_bags`. Then edit the
dataset and set **Result Cache** to *Disabled* so new Iceberg snapshots appear.

### Dashboard

**New Dashboard**, title `Ground Ops: <userXX>_Connecting Baggage Risk Monitor`
(Style → Dashboard Title → Arial Black, green).

All three visuals filter with this expression (**Validate & Save**, then
**Refresh Visual**):

```sql
alert_generated_at >= now() - interval '1' hour
```

| Visual | Configuration |
|---|---|
| KPI: *Count of At-Risk Bags for past 1 hour* | Measure `COUNT(DISTINCT bag_id)`; main text red; title blue |
| Vertical bars: *At-Risk Bags by Outbound Flight* | X `outbound_flight_id` (alias *Outbound Flight ID*); Y `COUNT(bag_id)` descending (alias *Count of Bags At Risk*); `risk_level` on Colors for a CRITICAL/HIGH stack with fixed colors |
| Table: *Priority Dispatch Table* | `bag_id`, `scan_location`, `outbound_flight_id`, `connection_window_mins` (integer format, ascending), `risk_level`; readable aliases; green header |

Risk-level display expression:

```sql
CASE
  WHEN [risk_level] = 'CRITICAL' THEN '🔴 CRITICAL'
  WHEN [risk_level] = 'HIGH' THEN '🟠 HIGH'
  ELSE [risk_level]
END as 'Risk Level'
```

## Teardown

1. Delete the Data Visualization dashboard.
2. Stop both Spark jobs.
3. Delete the Data Engineering resources.
4. `DROP TABLE harmonycatalog.<userXX>_aviation_db.at_risk_bags;`
5. Delete both Kafka topics.
6. Revoke the access key you created and delete `credentials.json`.
