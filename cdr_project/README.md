# CDR Ingestion, Aggregation & Data Lifecycle Management

Working implementation of the VII semester Big Data Analytics activity report (22CS71).
It uses synthetic data and runs on one machine.

## Run it

**Google Colab (easiest, nothing to install):** open `run_in_colab.ipynb` in Colab and upload `cdr_project.zip` when asked.

**Linux / macOS / WSL** (needs Python 3.10+ and Java 17 or 21):

    pip install -r requirements.txt
    python run_all.py              # add --records 1000000 for a bigger run
    python -m pytest tests

Native Windows is not recommended: Spark needs extra Hadoop files (`winutils.exe`) to write there. Use WSL or Colab.

Open `output/dashboard.html` afterwards.

## How it maps to the report

| Report | File | In this project |
|---|---|---|
| Kafka ingestion | `generate_cdrs.py`, `kafka/` | JSON files read one per micro-batch; Kafka optional |
| Validation, DLQ, 24 h dedup with RocksDB (4.1) | `ingest_stream.py`, `spark_common.py` | Spark Structured Streaming |
| Older data | `backfill_history.py` | Batch load so every tier has data |
| Hourly tower KPIs and billing (3.1, 4.2) | `aggregate_kpis.py` | ASR, drop rate, Erlangs, charges |
| Four-tier lifecycle (3.2) | `lifecycle_manager.py` | Local folders, ZSTD compaction, checksums, read-only vault |
| S3 / Glacier | `cloud/s3_lifecycle_policy.json` | Policy file only, not applied |
| ClickHouse hot tier | `sql/clickhouse_schema.sql` | Optional schema with 30-day TTL |

## Optional Kafka mode (not tested; needs Docker and internet)

    docker compose -f kafka/docker-compose.yml up -d
    python generate_cdrs.py
    python kafka/producer.py
    python ingest_stream.py --source kafka

Kafka may deliver everything in one micro-batch, in which case the late rows are kept rather than dropped.
Use a fresh topic (`docker compose down`, then `up`) for each run.

## What changed from the report's code

1. The streaming code wrote to one S3 path and the lifecycle code read a different bucket and prefix. Here both use one lake with `dt=` partitions.
2. The KPI aggregation was defined but never started. It now runs as its own job.
3. Bad records were filtered out silently. They now go to a dead letter queue with a reason.
4. All schema rules from section 2.2 are checked, not only duration and caller number. The 24 h rule is applied by the watermark.

## Limits

- Speed and size figures come from your machine. The report's 383,255 records/s and 120 million records are for a 6-node cluster and are **not** reproduced here.
- The dedup job writes with `foreachBatch`, which is at-least-once: a crash in mid-write can repeat a batch.
- The read-only vault is a demonstration, not real WORM storage.
- `run_all.py` deletes `data/` and `output/` before each run. Run `backfill_history.py` only once per generated dataset.
