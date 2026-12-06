"""Print a tour of the lakehouse: row counts, Iceberg metadata tables and time travel.

docker compose run --rm spark-init spark-submit /opt/lakehouse/jobs/inspect_lakehouse.py
"""

from lakehouse import config as c
from lakehouse.spark import get_spark


def show(spark, title: str, sql: str, n: int = 10) -> None:
    print(f"\n=== {title}")
    spark.sql(sql).show(n, truncate=False)


if __name__ == "__main__":
    spark = get_spark("inspect-lakehouse")

    counts = " UNION ALL ".join(f"SELECT '{t}' AS table_name, count(*) AS rows FROM {t}" for t in c.ALL_TABLES)
    show(spark, "Row counts per layer", counts)

    show(spark, "Why records were quarantined",
         f"SELECT error_reason, count(*) AS records FROM {c.SILVER_QUARANTINE} GROUP BY 1 ORDER BY 2 DESC")

    show(spark, "Latest fraud alerts", f"""
        SELECT window_start, card_id, txn_count, total_amount_inr, countries, alert_reasons
        FROM {c.GOLD_FRAUD_ALERTS} ORDER BY window_start DESC""")

    show(spark, "Spend by merchant category (last 10 closed 1-min windows)", f"""
        SELECT window_start, merchant_category, txn_count, total_amount_inr
        FROM {c.GOLD_CATEGORY_SPEND} ORDER BY window_start DESC, total_amount_inr DESC""")

    # ---- Iceberg metadata tables
    show(spark, "Iceberg snapshots of silver (each streaming commit is a snapshot)", f"""
        SELECT committed_at, snapshot_id, operation,
               summary['added-records'] AS added_records, summary['total-data-files'] AS total_files
        FROM {c.SILVER_TXN}.snapshots ORDER BY committed_at DESC""", 5)

    show(spark, "Silver partitions (hidden partitioning: day(event_ts) x bucket(8, card_id))", f"""
        SELECT partition, record_count, file_count FROM {c.SILVER_TXN}.partitions
        ORDER BY partition.event_ts_day DESC, partition.card_id_bucket""", 8)

    show(spark, "Data files per table (small files are compacted by the Airflow maintenance DAG)", " UNION ALL ".join(
        f"SELECT '{t}' AS table_name, count(*) AS data_files, round(avg(file_size_in_bytes)/1024, 1) AS avg_kb FROM {t}.files"
        for t in c.ALL_TABLES))

    # ---- time travel
    oldest = spark.sql(f"SELECT snapshot_id, committed_at FROM {c.SILVER_TXN}.snapshots ORDER BY committed_at LIMIT 1").first()
    if oldest:
        then = spark.sql(f"SELECT count(*) AS n FROM {c.SILVER_TXN} VERSION AS OF {oldest.snapshot_id}").first().n
        now = spark.sql(f"SELECT count(*) AS n FROM {c.SILVER_TXN}").first().n
        print(f"\n=== Time travel\nsilver rows at oldest retained snapshot {oldest.snapshot_id} "
              f"({oldest.committed_at}): {then}  ->  now: {now}")

    show(spark, "Latest data-quality run", f"""
        SELECT check_name, status, observed_value, threshold, checked_at FROM {c.AUDIT_DQ}
        WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {c.AUDIT_DQ}) ORDER BY check_name""")
    spark.stop()
