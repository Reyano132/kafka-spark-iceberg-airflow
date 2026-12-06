"""Data-quality checks on the lakehouse, scheduled by Airflow.

Every result is written to lake.audit.dq_results (so quality is queryable over time).
The job exits non-zero when a check fails, which fails the Airflow task.
"""

from __future__ import annotations

import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import Row

from lakehouse import config as c
from lakehouse.spark import get_spark


@dataclass
class Result:
    check_name: str
    table_name: str
    passed: bool
    observed_value: float
    threshold: float
    details: str


def run_checks(spark) -> list[Result]:
    s, q, b = c.SILVER_TXN, c.SILVER_QUARANTINE, c.BRONZE_RAW
    results: list[Result] = []

    dupes = spark.sql(f"SELECT count(*) - count(DISTINCT txn_id) AS v FROM {s}").first().v
    results.append(Result("txn_id_unique", s, dupes == 0, dupes, 0, "duplicate txn_id rows"))

    nulls = spark.sql(f"""
        SELECT count(*) AS v FROM {s}
        WHERE txn_id IS NULL OR card_id IS NULL OR amount IS NULL OR event_ts IS NULL""").first().v
    results.append(Result("required_fields_not_null", s, nulls == 0, nulls, 0, "rows missing required fields"))

    bad_amount = spark.sql(f"SELECT count(*) AS v FROM {s} WHERE amount <= 0").first().v
    results.append(Result("amount_positive", s, bad_amount == 0, bad_amount, 0, "rows with amount <= 0"))

    lag = spark.sql(f"""
        SELECT coalesce((unix_timestamp(current_timestamp()) - unix_timestamp(max(processed_at))) / 60.0, 1e9) AS v
        FROM {s}""").first().v
    results.append(Result("freshness_minutes", s, lag <= 15, round(lag, 2), 15, "minutes since last silver write"))

    rate = spark.sql(f"""
        WITH sv AS (SELECT count(*) n FROM {s} WHERE ingested_at >= current_timestamp() - INTERVAL 1 HOUR),
             qv AS (SELECT count(*) n FROM {q} WHERE ingested_at >= current_timestamp() - INTERVAL 1 HOUR)
        SELECT CASE WHEN sv.n + qv.n = 0 THEN 0 ELSE qv.n / (sv.n + qv.n) END AS v FROM sv, qv""").first().v
    results.append(Result("quarantine_rate_1h", q, rate <= 0.05, round(float(rate), 4), 0.05, "share of records quarantined in the last hour"))

    # Every bronze record (older than 5 min, so it had time to flow through) must end up in
    # silver, in quarantine, or be a duplicate of a txn_id already in silver.
    unaccounted = spark.sql(f"""
        WITH recent AS (
            SELECT kafka_partition, kafka_offset, get_json_object(payload, '$.txn_id') AS txn_id
            FROM {b}
            WHERE ingested_at BETWEEN current_timestamp() - INTERVAL 1 HOUR AND current_timestamp() - INTERVAL 5 MINUTES
        )
        SELECT count(*) AS v FROM recent r
        LEFT ANTI JOIN {q} qq ON r.kafka_partition = qq.kafka_partition AND r.kafka_offset = qq.kafka_offset
        LEFT ANTI JOIN {s} ss ON r.txn_id = ss.txn_id""").first().v
    results.append(Result("bronze_reconciliation_1h", b, unaccounted == 0, unaccounted, 0,
                          "bronze records missing from silver and quarantine"))

    gold_lag = spark.sql(f"""
        SELECT coalesce((unix_timestamp(current_timestamp()) - unix_timestamp(max(window_end))) / 60.0, 1e9) AS v
        FROM {c.GOLD_CATEGORY_SPEND}""").first().v
    results.append(Result("gold_freshness_minutes", c.GOLD_CATEGORY_SPEND, gold_lag <= 20, round(gold_lag, 2), 20,
                          "minutes since newest closed gold window"))
    return results


if __name__ == "__main__":
    spark = get_spark("data-quality")
    run_id, now = str(uuid.uuid4()), datetime.now(timezone.utc).replace(tzinfo=None)
    results = run_checks(spark)

    rows = [Row(run_id=run_id, check_name=r.check_name, table_name=r.table_name,
                status="PASS" if r.passed else "FAIL", observed_value=float(r.observed_value),
                threshold=float(r.threshold), details=r.details, checked_at=now) for r in results]
    spark.createDataFrame(rows).writeTo(c.AUDIT_DQ).append()

    for r in rows:
        print(f"{r.status:4}  {r.check_name:28} observed={r.observed_value:<12} threshold={r.threshold}")
    failed = [r.check_name for r in rows if r.status == "FAIL"]
    spark.stop()
    if failed:
        print(f"FAILED checks: {', '.join(failed)}")
        sys.exit(1)
