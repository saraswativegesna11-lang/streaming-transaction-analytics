# Streaming Transaction Analytics (Kafka · Spark Structured Streaming)

![CI](https://github.com/saraswativegesna11-lang/streaming-transaction-analytics/actions/workflows/ci.yml/badge.svg)

A near-real-time pipeline that reads card-transaction events from Kafka (or a folder of JSON files), validates them, removes replayed events, computes per-account tumbling-window aggregates and raises rule-based fraud signals, with checkpointing so a restart doesn't reprocess or lose data.

> **Representative portfolio project.** Written from scratch with synthetic events. It contains no employer or client code, data or configuration.

## Business problem

Fraud and operations teams need account activity summarized within minutes, not in tomorrow's batch. Event streams are messy: producers retry (duplicates), payloads are sometimes malformed, and events arrive late. The pipeline has to handle all three without double-counting or crashing.

## Architecture

```mermaid
flowchart LR
    P[Event producer<br/>scripts/generate_events.py] --> K[(Kafka topic<br/>transactions)]
    F[JSON files<br/>local / tests] -.-> R
    K --> R[readStream]
    R --> PJ[parse_events<br/>from_json + validity flag]
    PJ -- invalid --> DL[(dead_letter)]
    PJ -- valid --> DD[deduplicate<br/>watermark 10 min +<br/>dropDuplicatesWithinWatermark]
    DD --> EV[(events)]
    DD --> W[account_windows<br/>5-min tumbling]
    W --> FS[fraud_signals<br/>HIGH_VELOCITY / HIGH_SPEND / MULTI_COUNTRY]
    FS --> AW[(account_windows + alerts)]
```

Each sink has its own checkpoint (`_checkpoints/<sink>`), which gives exactly-once file output on restart.

## Key techniques

| Concern | Implementation |
|---|---|
| Malformed payloads | `from_json` with an explicit schema; rows failing required-field checks go to a **dead-letter** sink with the raw payload |
| Duplicate / replayed events | `withWatermark` + `dropDuplicatesWithinWatermark(["event_id"])`, with bounded state |
| Late data | 10-minute watermark; windows are emitted once in append mode after they close |
| Fraud rules | Thresholds in a `StreamConfig` dataclass, so they're easy to tune and test |
| Restarts | Checkpointed queries; a test re-runs the job and checks that nothing is duplicated |
| Testability | Transformations don't depend on the source or sink, so the same code runs on Kafka, files or Auto Loader |

## Quick start (file source, no Kafka needed)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt                  # Java 17+
python scripts/generate_events.py --out data/events
PYTHONPATH=src python -m streaming.job --source files --input data/events --output output
```

### With Kafka

```bash
docker compose up -d
pip install kafka-python
python scripts/generate_events.py --kafka localhost:9092 --topic transactions
PYTHONPATH=src spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  -m streaming.job --source kafka --bootstrap localhost:9092 --topic transactions --continuous
```

The Kafka source is a thin adapter (`read_kafka`). The automated tests cover the transformation, dedup, windowing and checkpoint logic using the file source.

## Tests

```bash
pytest -v
```

| Test | What it proves |
|---|---|
| `test_parse_flags_malformed_and_invalid` | Bad JSON and negative amounts are flagged, not fatal |
| `test_fraud_signals` | Each rule fires on its own and they can combine |
| `test_stream_end_to_end` | 212 input lines → 208 unique valid events, 2 replays removed, 2 dead-lettered; burst and multi-country accounts raise the expected alerts |
| `test_checkpoint_makes_rerun_idempotent` | Re-running against the same checkpoint adds no duplicate rows |

## On Databricks

Swap `read_files` for Auto Loader (`cloudFiles`) or keep Kafka, write with `format("delta")`, and run as a continuous Databricks Workflow task. Keep the thresholds in a config table so risk analysts can change them without a deploy.

## Limitations and next steps

- Rule-based signals only. A next step is scoring windows with an ML model served from a feature table.
- Alerts are written to a table. A `foreachBatch` sink could push them to a queue or case-management API.
- Add schema-registry (Avro/Protobuf) support for producer contracts.

## License

MIT
