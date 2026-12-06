"""Data-quality checks every 15 minutes.

Results land in lake.audit.dq_results; a failed check fails the task (and would page
someone in a real setup via on_failure_callback / Slack / email).
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG

from common.spark_task import spark_job

with DAG(
    dag_id="lakehouse_data_quality",
    description="Uniqueness, null, freshness, quarantine-rate and bronze->silver reconciliation checks",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["iceberg", "data-quality"],
) as dag:
    spark_job("run_dq_checks", "data_quality.py")
