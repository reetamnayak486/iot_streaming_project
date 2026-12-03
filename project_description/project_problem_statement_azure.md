# Project 4 (Azure Edition): Real-Time IoT Smart Building Pipeline with Security, Reusable Components & Monitoring

Failure handling, secrets management, custom reusable components, data quality + profiling,
and an end-to-end streaming architecture, built on **Azure Event Hubs, Databricks and Delta Lake**.

---

## 1. Project Overview

Build a production-style **streaming** pipeline for IoT sensor data on Azure. Events are published
to Event Hubs, processed by Spark Structured Streaming on Databricks, validated inline, and stored
in a medallion lakehouse on ADLS Gen2. The pipeline includes failure recovery, credentials managed
through Key Vault, custom reusable Python components, automated data quality profiling, and
monitoring and alerting through Azure Monitor.

The Azure services connect tightly here: the alert component calls an Azure Monitor / Log Analytics
endpoint, credentials come from Key Vault through a Databricks secret scope, failure handling maps
to Databricks job monitoring, and data quality results feed a monitoring dashboard.

### Concept mapping (original project -> this version)

| Original (Airflow / GCP)                         | This version (Azure / Databricks)                                   |
|--------------------------------------------------|---------------------------------------------------------------------|
| Airflow DAG, `@every 15 min`                     | Continuous **Databricks Workflows** job running streaming queries   |
| Retries, exponential backoff, trigger rules      | Job retries, checkpoints, task "Run if" conditions, in-code retry decorator |
| Custom Sensor (`IoTDataFileSensor`)              | Custom `StreamFreshnessMonitor` class (is fresh data arriving?)     |
| Custom Operator (`GCPMonitoringAlertOperator`)   | Custom `AzureMonitorAlertPublisher` class                           |
| GCP Secret Manager as Secrets Backend            | **Azure Key Vault** + Key Vault-backed Databricks secret scope      |
| Pandas profiling / quality checks                | Inline PySpark quality checks + quarantine + profiling notebook     |
| Pub/Sub -> Dataflow -> BigQuery                  | **Event Hubs -> Databricks Structured Streaming -> Delta Lake**     |
| GCP Monitoring, Logs, Cost                       | **Azure Monitor, Log Analytics, Cost Management**                   |

---

## 2. Problem Statement

A smart building company deploys IoT sensors across five buildings. Sensors emit readings every
15 seconds covering temperature, humidity, CO2 levels, and motion detection. The data team needs a
production pipeline that:

- Ingests sensor events in real time through **Azure Event Hubs**
- Runs automated **data quality checks and profiling** on the stream, isolating bad records
- Uses a custom **stream freshness monitor** to detect when sensors stop sending data
- Uses a custom **alert publisher** to push summary alerts to an Azure Monitor endpoint
- Manages all credentials through **Key Vault** rather than hard-coding them in notebooks or configs
- Handles failures gracefully: automatic restarts, checkpoint recovery, retries, and always-run cleanup
- Provides a full streaming architecture with monitoring, alerting and cost awareness

---

## 3. Dataset

File: `iot_sensor_readings.csv` (50 sample events), used as the **replay source** for a simulator.

| Column              | Type     | Description                                                   |
|---------------------|----------|---------------------------------------------------------------|
| event_id            | String   | Unique event identifier                                       |
| event_timestamp     | Datetime | Time the reading was captured                                 |
| device_id           | String   | Sensor device identifier                                      |
| device_type         | String   | Temperature Sensor / Motion Sensor / Air Quality Monitor      |
| location            | String   | Building location (Building-A through E)                      |
| floor               | Integer  | Floor number within the building                              |
| temperature_c       | Float    | Temperature in Celsius                                        |
| humidity_pct        | Float    | Relative humidity percentage                                  |
| pressure_hpa        | Float    | Atmospheric pressure in hPa                                   |
| co2_ppm             | Integer  | CO2 concentration in parts per million                        |
| motion_detected     | String   | Whether motion was detected (Yes/No)                          |
| battery_level_pct   | Integer  | Device battery level percentage                               |
| signal_strength_dbm | Integer  | WiFi signal strength in dBm                                   |
| alert_triggered     | String   | Whether an alert was triggered (Yes/No)                       |

**Simulator behaviour:** loops over the CSV, generates fresh `event_id`s and current timestamps, sends one
event per device every 15 seconds (for example 50 devices = about 3.3 events/sec), and can deliberately inject
**bad records, duplicates, late events and a "sensor outage"** so every failure path can be demonstrated.

---

## 4. Tasks

### Task 1: Failure Handling and Recovery
Create a continuous Databricks Workflows job `iot_streaming_job` (defined as code in a Databricks Asset Bundle).

1. Configure job-level **max retries** and **retry interval**; add an in-code **retry with exponential backoff**
   decorator for external calls (for example the Log Analytics push), since job retries are fixed-interval.
2. Use **checkpoint locations** in ADLS for every streaming query so a restart resumes from the last committed offset.
3. Add task `stream_freshness_check`: verifies fresh events are arriving; if none arrive within the threshold
   (for example 2 minutes), it raises a "stale stream" alert rather than failing silently.
4. Add task `process_sensor_data` (streaming gold layer) that continuously computes:
   - average temperature per building (60-second windows)
   - count of alerts per device type
   - list of devices with battery < 70% (low-battery watchlist table)
5. Add task `send_failure_alert` with **Run if: at least one failed**, so it only runs when an upstream task fails
   (equivalent of `one_failed`). It also fires an **Azure Monitor alert rule** on job-run failure.
6. Add task `cleanup` with **Run if: all done** that always runs: gracefully stops queries, flushes final metrics,
   writes a run summary row.
7. Use `foreachBatch` with Delta **`MERGE` on `event_id`** so replays after failure do not create duplicates.

### Task 2: Secrets and Security
8. Store all credentials in **Azure Key Vault** (Event Hubs connection string, Log Analytics client secret, etc.).
9. Create a **Key Vault-backed Databricks secret scope** and read values with `dbutils.secrets.get(scope, key)`;
   verify secret values are redacted in notebook output.
10. Authenticate pipeline components with a **service principal / Managed Identity** and apply **RBAC at least
    privilege** (for example Storage Blob Data Contributor only on the required containers).
11. Pass non-secret configuration (for example `IOT_PROJECT_ID=smart-buildings-prod`) via **cluster environment
    variables / job parameters**, and secret-backed values via the `{{secrets/<scope>/<key>}}` reference, never in code.
12. Keep secrets out of Git, notebooks and Terraform files (use variables and CI secrets).

### Task 3: Custom Reusable Components (replaces Airflow plugins)
Package these in a Python library `iot_pipeline_lib`, built as a wheel and installed on the job cluster.

**`StreamFreshnessMonitor`** (replaces the file sensor)
13. Constructor takes `table_or_stream`, `max_lag_seconds`, `poll_interval`, `timeout`.
14. Method `is_fresh()` returns True if `now - max(event_timestamp)` is within the threshold, otherwise False.
15. Runs as the first task in the job, and is also used to raise the stale-stream alert.

**`AzureMonitorAlertPublisher`** (replaces the GCP monitoring operator)
16. Constructor takes `project_id`, `metric_name`, `alert_message` (plus endpoint settings from Key Vault).
17. Method `publish()` logs `ALERT to Azure Monitor: project={project_id}, metric={metric_name}, message={alert_message}`
    and sends the payload to Log Analytics through the **Logs Ingestion API** (with a local/simulated mode for testing).
18. Used after `process_sensor_data` to publish summary metrics, and by the failure alert task.

### Task 4: Data Quality and Profiling
Implement quality checks **inline in the silver streaming stage**.

19. Profile metrics per micro-batch / window: null count per column, min/max temperature per building,
    count of `alert_triggered` Yes vs No, devices with `battery_level_pct` < 70.
20. Row-level rules, with violations routed to `silver.quarantine_events` plus a reason:
    - `event_id` null
    - `temperature_c` > 50 or < 0
    - `co2_ppm` > 1000
    - schema parse failures, duplicates (via watermark-based dedupe)
21. **Circuit breaker:** if the invalid-record ratio in a window exceeds a threshold (for example 20%),
    publish a critical alert (and optionally fail the job so the failure path is exercised).
22. Optional profile report: a Databricks job runs `ydata-profiling` (`ProfileReport(df, title='IoT Sensor Profile')`)
    on a sample of the silver table and stores the HTML in **ADLS** (not local `/tmp`), or use
    **Databricks Lakehouse Monitoring** for profiling and drift.
23. Write a per-window **quality score** to `gold.quality_metrics` and surface it on a dashboard
    (Databricks SQL or Azure Monitor Workbook) with an alert when it drops below the threshold.

### Task 5: End-to-End Streaming Architecture
24. Provide a text/diagram architecture (see Section 5).
25. Describe at least 3 streaming transforms: parse and validate JSON against a schema; deduplicate on `event_id`
    within a watermark; 60-second tumbling-window aggregates per building and device type; enrichment (event date,
    ingestion time, device metadata).
26. Table design: Delta tables partitioned by **`event_date`** (derived from `event_timestamp`), optimised with
    Z-ORDER on `location, device_id`; schema enforced with explicit `StructType`.
27. Monitoring and alerts (Azure Monitor): Event Hubs incoming vs outgoing messages and throttled requests,
    consumer lag / offsets behind, Databricks job failure, streaming input rate and batch duration,
    quality score below threshold, sensor thresholds (CO2 > 1000, temp > 35°C, battery < 10%).
28. Cost components (24x7): Event Hubs (throughput units / capacity + ingress), Databricks (DBUs + VM cost
    for the cluster), ADLS Gen2 (storage + transactions), Log Analytics (ingestion per GB), Key Vault operations.
    Document how to reduce cost (trigger interval, autoscaling, smaller cluster, retention, stop when idle).

---

## 5. Solution Architecture

```
 IoT Sensors / Simulator (CSV replay, 1 event / device / 15s)
        │
        ▼
 Azure IoT Hub (optional) ──► Azure Event Hubs  (hub: iot-sensor-readings, partition key = device_id)
                                       │
                                       ▼
                    Databricks Structured Streaming (continuous Workflows job)
                                       │
        ┌──────────────────────────────┼───────────────────────────────────────┐
        ▼                              ▼                                       ▼
   BRONZE                          SILVER                                   GOLD
   raw_events                      sensor_events (valid, deduped)           sensor_aggregates_1min
   (raw payload +                  quarantine_events (invalid + reason)     building_avg_temp, alert_counts
    Kafka/EH metadata,             ─ schema / null / range checks           low_battery_devices
    partitioned by date)           ─ dedupe on event_id (watermark)         alerts, quality_metrics
                                       │
                                       ├──► StreamFreshnessMonitor ──► stale-stream alert
                                       │
                                       └──► AzureMonitorAlertPublisher ──► Log Analytics ──► Azure Monitor alerts
                                                                                            └─► Action Group (email / Teams)

 Cross-cutting:  Key Vault (secrets) ─ Managed Identity + RBAC ─ ADLS checkpoints ─ Terraform ─ GitHub Actions
 Serving:        Databricks SQL dashboard / Power BI on gold tables
```

### Failure flow (maps to trigger rules)

```
 [stream_freshness_check] ─► [stream_bronze] ─► [stream_silver_quality] ─► [process_sensor_data / alerts]
                                      │ (any task fails)
                                      ▼
                       [send_failure_alert]   Run if: at least one failed
                                      │
                                      ▼
                              [cleanup]       Run if: all done  (always)
```

---

## 6. Tech Stack

| Layer                      | Technology                                                            |
|----------------------------|-----------------------------------------------------------------------|
| Ingestion                  | Azure Event Hubs (Standard tier), optional Azure IoT Hub              |
| Stream processing          | Databricks, PySpark Structured Streaming                              |
| Storage / lakehouse        | ADLS Gen2, Delta Lake (bronze / silver / gold)                        |
| Orchestration              | Databricks Workflows (continuous job, task dependencies, Run-if rules)|
| Secrets & identity         | Azure Key Vault, Key Vault-backed secret scope, Managed Identity / service principal, RBAC |
| Custom components          | Python library `iot_pipeline_lib` (wheel): `StreamFreshnessMonitor`, `AzureMonitorAlertPublisher` |
| Data quality & profiling   | PySpark inline rules, quarantine table, `ydata-profiling` (optional), Lakehouse Monitoring (optional) |
| Monitoring & alerting      | Azure Monitor, Log Analytics (Logs Ingestion API), Action Groups      |
| Visualization              | Databricks SQL dashboards or Power BI                                 |
| Infrastructure as code     | Terraform                                                             |
| CI/CD                      | GitHub Actions, Databricks Asset Bundles                              |
| Testing                    | pytest (local PySpark), chispa (optional DataFrame assertions)        |
| Language                   | Python 3.10+, SQL                                                     |

---

## 7. Deliverables

- `databricks/notebooks/` : bronze, silver (quality), gold, alerts, quality-metrics notebooks
- `iot_pipeline_lib/stream_freshness_monitor.py` : custom freshness component
- `iot_pipeline_lib/azure_monitor_alert_publisher.py` : custom alert component
- `databricks/bundle/databricks.yml` : job definition with retries and Run-if conditions
- `simulator/iot_event_generator.py` : CSV replay with bad/duplicate/late/outage injection
- `infra/` : Terraform for Event Hubs, ADLS, Databricks, Key Vault, Log Analytics, alert rules
- `.github/workflows/` : CI (lint + tests) and CD (deploy)
- `docs/architecture.md` : architecture diagram, design decisions, monitoring and cost notes
- `README.md` : setup steps, screenshots of dashboards, alerts and failure drills
