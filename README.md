# Real-Time Card Transactions Lakehouse

**Kafka → Spark Structured Streaming → Apache Iceberg, orchestrated by Apache Airflow**

![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1-231F20?logo=apachekafka)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark)
![Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.12-4E8EE9)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python)
![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions)

A streaming data platform for a retail bank's card transactions, built to run on a laptop with one command.
Synthetic card swipes are published to Kafka, processed continuously by Spark into an Iceberg
**bronze → silver → gold** lakehouse, and checked and maintained by Airflow.

The data is deliberately messy, as it would be in production: **duplicates, late-arriving events,
malformed payloads and fraud bursts** are injected so the pipeline has something real to handle.

---

## Architecture

```mermaid
flowchart LR
    P[Python producer<br/>~20 card txns/s<br/>+ duplicates, late,<br/>malformed, fraud] -->|JSON, key = card_id| K[(Kafka<br/>card-transactions<br/>3 partitions)]

    subgraph S[Spark Structured Streaming - one app, 4 queries]
        B[bronze_ingest<br/>raw payload + offsets]
        SV[silver_transform<br/>parse, validate,<br/>dedupe, MERGE]
        G1[gold_category_spend<br/>1-min windows]
        G2[gold_fraud_alerts<br/>2-min windows + rules]
    end

    K --> B
    B -->|Iceberg incremental read| SV
    SV -->|Iceberg incremental read<br/>3-min watermark| G1
    SV --> G2

    subgraph I[Apache Iceberg - JDBC catalog in Postgres]
        BR[(bronze.card_transactions_raw)]
        SL[(silver.card_transactions)]
        Q[(silver.card_transactions_quarantine)]
        CS[(gold.merchant_category_spend_1m)]
        FA[(gold.fraud_alerts)]
        DS[(gold.daily_card_summary)]
        DQ[(audit.dq_results)]
    end

    B --> BR
    SV --> SL
    SV --> Q
    G1 --> CS
    G2 --> FA

    subgraph A[Airflow 3 - DockerOperator launches short-lived Spark containers]
        M[lakehouse_maintenance<br/>hourly]
        C[lakehouse_data_quality<br/>every 15 min]
        D[daily_card_summary<br/>daily]
    end

    M -.compaction, snapshot expiry.-> I
    C -.7 checks.-> DQ
    D -.MERGE.-> DS
```

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `bronze.card_transactions_raw` | Every Kafka message exactly as received, with topic/partition/offset lineage |
| Silver | `silver.card_transactions` | Parsed, typed, validated and de-duplicated transactions, amounts converted to INR |
| Silver | `silver.card_transactions_quarantine` | Rejected records with the reason (`malformed_json`, `non_positive_amount`, ...) and the raw payload |
| Gold | `gold.merchant_category_spend_1m` | Spend per merchant category in 1-minute event-time windows |
| Gold | `gold.fraud_alerts` | Cards that tripped a fraud rule in a 2-minute window (velocity, multi-country, high spend) |
| Gold | `gold.daily_card_summary` | Per-card daily aggregates, built in batch by Airflow |
| Audit | `audit.dq_results` | History of every data-quality check |

---

## What this project demonstrates

**Streaming (Spark Structured Streaming)**
- Kafka source with `maxOffsetsPerTrigger` back-pressure and per-query checkpoints, so a restart resumes exactly where it stopped
- **Iceberg as a streaming source**: silver and gold read the layer below incrementally, snapshot by snapshot
- **Event-time windows with watermarks** to handle late events (up to 3 minutes late)
- **Idempotent `foreachBatch` sink**: `MERGE INTO ... WHEN NOT MATCHED THEN INSERT`, so replayed micro-batches never create duplicates
- Two levels of deduplication: inside each micro-batch (window function), and across batches (MERGE on `txn_id`)
- Schema enforcement with a **quarantine table** instead of silently dropping bad records

**Apache Iceberg**
- Hidden partitioning: `days(event_ts)` + `bucket(8, card_id)`, so queries never need to know the partition columns
- ACID `MERGE INTO`, including `WHEN NOT MATCHED BY SOURCE ... DELETE` for idempotent batch rebuilds
- **Time travel** (`VERSION AS OF`) and metadata tables (`.snapshots`, `.files`, `.partitions`)
- Table maintenance for streaming workloads: `rewrite_data_files` (small-file compaction), `expire_snapshots`,
  `rewrite_manifests`, `remove_orphan_files`
- Metadata hygiene (`write.metadata.delete-after-commit.enabled`) so frequent streaming commits don't pile up metadata files

**Orchestration and data quality (Airflow 3)**
- Airflow stays lightweight: each Spark batch job runs in its own container through **DockerOperator**, using the
  same image as the streaming job, via a restricted **Docker socket proxy**
- **Dynamic task mapping**: one maintenance task per table
- 7 automated data-quality checks, including **bronze → silver reconciliation** (every Kafka record is accounted for
  as valid, quarantined or duplicate), stored in an audit table

**Engineering practice**
- Transformations are pure functions, unit tested with PySpark (19 tests)
- GitHub Actions CI: ruff lint, unit tests, compose validation and image build
- Everything pinned (images, jars, Python packages) and reproducible with one command

---

## Quick start

**Requirements:** Docker Desktop with at least **6 GB** of memory, and about 6 GB of disk for images.

```bash
git clone https://github.com/<your-user>/kafka-spark-iceberg-airflow.git
cd kafka-spark-iceberg-airflow
docker compose up -d --build
```

The first build downloads base images and jars (a few minutes). After that:

| What | Where |
|---|---|
| Airflow UI (no login in this local demo) | http://localhost:8088 |
| Spark UI, Structured Streaming tab | http://localhost:4040/StreamingQuery/ |
| Kafka UI (optional, `docker compose --profile ui up -d`) | http://localhost:8085 |
| Kafka from your host | `localhost:9094` |

Gold windows close after the event-time watermark passes, so **fraud alerts and category spend appear about
4-5 minutes after start-up**.

### Explore the lakehouse

```bash
# Row counts, quarantine reasons, fraud alerts, Iceberg snapshots/partitions/files and a time-travel query
docker compose run --rm spark-init spark-submit /opt/lakehouse/jobs/inspect_lakehouse.py

# Ad-hoc SQL against the Iceberg catalog
docker compose run --rm spark-init spark-sql
```

```sql
SELECT window_start, card_id, txn_count, countries, alert_reasons
FROM lake.gold.fraud_alerts ORDER BY window_start DESC LIMIT 10;

SELECT error_reason, count(*) FROM lake.silver.card_transactions_quarantine GROUP BY 1;

-- Time travel
SELECT snapshot_id, committed_at, operation FROM lake.silver.card_transactions.snapshots;
SELECT count(*) FROM lake.silver.card_transactions VERSION AS OF <snapshot_id>;
```

### Run the Airflow DAGs now instead of waiting for the schedule

```bash
docker exec lakehouse-airflow airflow dags trigger lakehouse_data_quality
docker exec lakehouse-airflow airflow dags trigger lakehouse_maintenance
docker exec lakehouse-airflow airflow dags trigger daily_card_summary
```

Or click ▶ on the DAG in the Airflow UI.

### Stop / reset

```bash
docker compose stop          # pause; data and checkpoints are kept
docker compose down -v       # remove everything, including the lakehouse data
```

---

## Airflow DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `lakehouse_data_quality` | every 15 min | Uniqueness of `txn_id`, required fields, positive amounts, silver freshness, quarantine rate < 5 %, bronze → silver reconciliation, gold freshness. Results go to `audit.dq_results`; any failure fails the task. |
| `lakehouse_maintenance` | hourly | For each table: compact small files, expire snapshots older than 2 h (keep last 20), rewrite manifests, remove orphan files. |
| `daily_card_summary` | daily | Per-card daily aggregates (spend, merchants, countries, online share, fraud alerts) merged into gold. Manual runs summarise today, or the date in the `run_date` param (backfills). |

## Fraud rules

A card is flagged when, inside one 2-minute event-time window, it has:

| Rule | Condition |
|---|---|
| `velocity` | 6 or more transactions |
| `multi_country` | transactions in 2 or more countries (impossible travel) |
| `high_spend` | total spend of ₹1,00,000 or more |

Each alert lists all rules that fired and a `risk_score` (number of rules).

---

## Project structure

```
├── docker-compose.yml           # the whole platform
├── docker/
│   ├── spark/                   # Spark 3.5 + Iceberg + Kafka image, catalog config
│   ├── airflow/                 # Airflow 3 + Docker provider
│   └── postgres/init.sql        # Airflow DB + Iceberg JDBC catalog DB
├── producer/                    # synthetic transaction generator -> Kafka
├── src/lakehouse/               # shared code: config, schemas, transforms, table DDL
├── jobs/                        # spark-submit entry points
│   ├── streaming_pipeline.py    #   continuous bronze/silver/gold
│   ├── maintenance.py           #   Iceberg compaction & snapshot expiry
│   ├── data_quality.py          #   DQ checks -> audit table
│   ├── daily_card_summary.py    #   daily batch MERGE
│   └── inspect_lakehouse.py     #   demo / exploration
├── airflow/dags/                # 3 DAGs + DockerOperator helper
├── tests/                       # PySpark unit tests + generator tests
└── .github/workflows/ci.yml
```

## Design decisions

- **Iceberg incremental reads between layers** instead of reading Kafka three times: each layer is replayable from
  the one below, and bronze keeps the raw payload for reprocessing.
- **Insert-only MERGE for silver**: Iceberg writes it as an append snapshot, so gold can keep streaming from silver
  while silver itself stays free of duplicates across restarts.
- **JDBC catalog in Postgres + local warehouse volume** keeps the stack small. The catalog is configuration only;
  switching to a REST catalog (Polaris/Nessie) or AWS Glue with S3 changes `spark-defaults.conf`, not code.
- **DockerOperator over SparkSubmitOperator**: no Java or Spark in the Airflow image, and batch jobs run in exactly
  the same environment as the streaming job.

## Running the tests locally

```bash
docker run --rm lakehouse-spark:latest python3 -m pytest     # inside the Spark image
# or, with Java 17 and Python 3.10+:
pip install -r requirements-dev.txt && pytest
```

## Troubleshooting

- **Port already in use**: change the host side of the port in `docker-compose.yml` (e.g. `"8089:8080"` for Airflow).
- **Containers restarting or slow**: give Docker Desktop more memory (Settings → Resources), or lower
  `EVENTS_PER_SECOND` (e.g. `EVENTS_PER_SECOND=5 docker compose up -d`).
- **Logs**: `docker compose logs -f spark-streaming` (or `producer`, `airflow`).
