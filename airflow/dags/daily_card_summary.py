"""Daily per-card summary (batch) built from the streaming silver and gold tables.

Scheduled runs summarise the previous day. Triggering manually summarises today, or the
date given in the `run_date` param - handy for backfills and for demos.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param, task

from common.spark_task import spark_job

with DAG(
    dag_id="daily_card_summary",
    description="Idempotent MERGE of per-card daily aggregates into gold.daily_card_summary",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    params={"run_date": Param("", type="string", description="YYYY-MM-DD; empty = default")},
    tags=["iceberg", "batch"],
) as dag:

    @task
    def resolve_run_date(params=None, logical_date=None, dag_run=None) -> str:
        if params and params.get("run_date"):
            return params["run_date"]
        # A scheduled run fires at midnight UTC and summarises the day that just ended.
        if dag_run is not None and dag_run.run_type == "scheduled" and logical_date is not None:
            return (logical_date - timedelta(days=1)).date().isoformat()
        return datetime.now(timezone.utc).date().isoformat()

    run_date = resolve_run_date()
    build = spark_job(
        "build_daily_card_summary",
        "daily_card_summary.py",
        "--date", "{{ ti.xcom_pull(task_ids='resolve_run_date') }}",
    )
    run_date >> build
