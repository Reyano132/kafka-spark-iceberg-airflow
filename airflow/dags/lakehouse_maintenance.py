"""Hourly Iceberg maintenance: compaction, snapshot expiry, manifest rewrite, orphan cleanup.

Streaming commits every 10-30 seconds, so without this the tables fill up with small
files and snapshots and queries slow down. One mapped task per table, run one at a time.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG

from common.spark_task import spark_job_kwargs

TABLES = [
    "lake.bronze.card_transactions_raw",
    "lake.silver.card_transactions",
    "lake.silver.card_transactions_quarantine",
    "lake.gold.merchant_category_spend_1m",
    "lake.gold.fraud_alerts",
    "lake.gold.daily_card_summary",
    "lake.audit.dq_results",
]

with DAG(
    dag_id="lakehouse_maintenance",
    description="Compact small files and expire snapshots on every Iceberg table",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["iceberg", "maintenance"],
) as dag:
    base = spark_job_kwargs("maintenance.py")
    base.pop("command")
    DockerOperator.partial(
        task_id="maintain_table",
        max_active_tis_per_dagrun=1,
        **base,
    ).expand(
        command=[["spark-submit", "--driver-memory", "1g", "/opt/lakehouse/jobs/maintenance.py", "--table", t] for t in TABLES]
    )
