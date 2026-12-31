# IoT Sensor Analytics | Databricks Lakeflow SDP

An end-to-end data engineering project: processing synthetic IoT sensor readings with **Azure Databricks**, **Spark Structured Streaming**, **Auto Loader**, **Delta Lake**, and **Lakeflow Spark Declarative Pipelines (SDP)**.

The project demonstrates incremental ingestion, Medallion architecture, data quality enforcement, quarantine handling, event-time deduplication, SCD Type 2 history, and time-aware analytics. It uses JSON files rather than a Kafka broker.

## Architecture

![Lakeflow SDP pipeline graph](images/lakeflow-pipeline-graph.png)

The Lakeflow pipeline is configured in **triggered** mode with **serverless compute**. Pipeline-managed streaming state and checkpoints are separate from the earlier standalone notebook experiments.

## Technology and patterns

- **Spark Structured Streaming:** incremental reads and event-time processing.
- **Auto Loader (`cloudFiles`):** JSON ingestion from Unity Catalog Volumes.
- **Delta Lake:** persistent Bronze, Silver, and analytical outputs.
- **Lakeflow SDP:** declarative streaming tables, materialized views, and orchestration.
- **Data Quality Expectations:** `expect_or_drop` on Silver, with metrics in the pipeline UI.
- **Quarantine:** a separate branch from Bronze retaining invalid events and rejection reasons.
- **Deduplication:** `dropDuplicatesWithinWatermark(["event_id"])` with a 10-minute event-time watermark.
- **AUTO CDC / SCD Type 2:** historical versions of sensor location metadata using `device_id` and `effective_from`.
- **Temporal join:** matches readings to the sensor-location version valid at the event timestamp.
- **Window aggregations:** 5-minute temperature and humidity metrics.
- **Anomaly classification:** illustrative temperature thresholds (>30°C high, <18°C low) in a standalone Gold notebook.

## Data model

**Sensor event** (synthetic JSON):

```json
{
  "event_id": "evt-example-001",
  "device_id": "sensor_001",
  "event_timestamp": "2026-12-28T10:15:00Z",
  "temperature": 24.5,
  "humidity": 61.2,
  "battery_level": 87,
  "location": "Warsaw"
}
```

The event generator's `location` is synthetic and independently randomized. For historical reporting, **`dim_sensor_sdp` is the authoritative location source**.

The SCD2 dimension contains `device_id`, `location`, `__START_AT`, and `__END_AT`. A version matches a reading when:

```sql
reading.device_id = dimension.device_id
AND reading.event_timestamp >= dimension.__START_AT
AND (reading.event_timestamp < dimension.__END_AT OR dimension.__END_AT IS NULL)
```

Intervals are start-inclusive and end-exclusive, avoiding overlapping matches at change boundaries.

## Pipeline components

| Component | Purpose |
| --- | --- |
| `iot_bronze_sdp` | Raw IoT events from JSON files |
| `iot_silver_sdp` | Typed, validated, deduplicated readings |
| `iot_quarantine_sdp` | Invalid events with rejection reasons |
| `iot_gold_sdp` | Five-minute metrics by device |
| `sensor_changes_sdp` | Incremental sensor metadata changes |
| `dim_sensor_sdp` | AUTO CDC SCD Type 2 location history |
| `iot_gold_location_sdp` | Five-minute metrics enriched with historical location |

Core pipeline transformation files are organized by responsibility:

```text
transformations/
  bronze_ingestion.py
  silver_ingestion.py
  quarantine.py
  gold_aggregation.py
  sensor_metadata.py
  gold_location.py
```

Standalone notebooks were also used to generate synthetic data, explore streaming/checkpointing, implement a manual SCD2 comparison, and test anomaly classification. They are not required to run as Lakeflow transformation sources.

## Observed PoC results

The following outcomes were observed in the test environment:

| Validation | Observed result |
| --- | --- |
| Bronze ingestion | 403 events |
| Silver output | 400 valid events |
| Data quality expectation | 3 dropped events (0.7%); 400 written (99.3%) |
| Quarantine | 3 invalid events with expected rejection reasons |
| Initial Gold aggregation | 35 groups covering 400 readings |
| AUTO CDC SCD2 initial history | 7 historical versions across 4 sensors |
| Temporal Gold before metadata correction | 400 readings; 75 with missing location |
| Temporal Gold after adding `sensor_005` metadata | 400 readings; no missing locations |

The three deliberately invalid records represented an out-of-range temperature, a missing `device_id`, and an out-of-range humidity value. Their quarantine reasons matched expectations.

After adding `sensor_005` to the metadata feed, the historical-location Gold result changed from **Gdansk 160 / Warsaw 165 / NULL 75** to **Gdansk 160 / Warsaw 240 / NULL 0**, preserving the total of 400 readings.

A separate manual Delta SCD2 implementation produced the expected history and detected no new changes when the same input was reevaluated. This is a bounded idempotency check, not proof of transactional recovery across its separate update and append operations.

## Running the project

1. Use an authorized Databricks workspace with Unity Catalog, Lakeflow pipelines, and permission to create isolated project assets.
2. Create a dedicated schema and managed Volume. The PoC used `demos_pocs.poc_streaming` and `/Volumes/demos_pocs/poc_streaming/iot_landing/`.
3. Run the synthetic sensor event generator in a **regular notebook**, writing JSON Lines to `incoming/`.
4. Run the synthetic sensor metadata generator in a **regular notebook**, writing JSON Lines to `sensor_metadata/`.
5. Configure a triggered Lakeflow pipeline with `transformations/` as its source directory and the project catalog/schema as its default output location.
6. Run a **Dry run** to validate definitions, then run the pipeline and inspect the graph, output tables, and expectation metrics.
7. Query the Silver, quarantine, SCD2 dimension, and Gold tables to validate counts and historical enrichment.

**Do not run generators inside Lakeflow transformation files.** Those files may be evaluated multiple times during planning. Use distinct input files for new events and avoid resetting streaming checkpoints or running full refreshes without understanding the impact.

## Local Kafka Integration

As an extension of the Databricks IoT Sensor Analytics PoC, a local
Apache Kafka and Spark Structured Streaming environment was implemented
using Docker.

### Architecture

Python IoT Producer → Apache Kafka → Spark Structured Streaming → Delta Bronze

### Technology Stack

- Apache Kafka 4.4.0 (KRaft mode)
- Apache Spark 4.0.5
- Delta Lake 4.0.0
- Docker Compose
- Python with confluent-kafka
- Spark Structured Streaming

### Implementation

The Python producer generates synthetic IoT sensor events and publishes
them to the `iot-sensor-events` Kafka topic.

The topic contains three partitions, with `device_id` used as the
message key to maintain ordering within each sensor's partition.

Spark Structured Streaming consumes Kafka messages, parses JSON
payloads, and writes the results to a local Delta Lake Bronze layer.

Kafka metadata, including topic, partition, and offset, is retained
for traceability.

The streaming job uses `availableNow=True` and a persistent checkpoint
to support incremental processing across executions.

### Validation Results

| Test | Result |
|------|--------|
| Kafka producer and consumer communication | Passed |
| Spark batch read from Kafka | Passed |
| Kafka to Delta Bronze streaming ingestion | Passed |
| Initial ingestion | 100 unique events |
| Incremental ingestion | 200 unique events |
| Checkpoint reuse | Executed successfully |
| Total Bronze row-count reconciliation | 200 |

## Scope and limitations

This is a **functional PoC**, not a production deployment.

- The event stream is simulated with JSON files; no Kafka broker is used.
- Deduplication and watermarking are implemented, but controlled duplicate, late-arrival, and restart-recovery stress tests remain outstanding.
- Checkpointing was exercised through incremental ingestion; full failure/recovery guarantees were not independently validated.
- SCD2 metadata is synthetic and intentionally separate from randomized event locations.
- The anomaly thresholds are illustrative, not calibrated detection models.
- Monitoring, CI/CD, access controls, cost controls, and production operations require further work.



## Status

**Functional PoC completed.** The main ingestion, quality, SCD2, and analytics flows were materialized and checked against observed outputs. Advanced streaming resilience tests and production hardening are explicitly out of scope for this iteration.
