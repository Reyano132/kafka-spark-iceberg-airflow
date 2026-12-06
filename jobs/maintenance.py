"""Iceberg table maintenance for a streaming lakehouse.

Streaming writes commit every few seconds, which leaves many small files and snapshots.
This job (scheduled hourly by Airflow) runs, per table:

  1. rewrite_data_files   - compact small files into ~128 MB files (bin-pack)
  2. expire_snapshots     - drop old snapshots (time travel window = SNAPSHOT_RETENTION_HOURS)
  3. rewrite_manifests    - re-cluster manifests so planning stays fast
  4. remove_orphan_files  - delete files no snapshot references (older than 3 days)

Usage: spark-submit maintenance.py --table lake.silver.card_transactions
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from lakehouse import config as c
from lakehouse.spark import get_spark

SNAPSHOT_RETENTION_HOURS = 2
RETAIN_LAST_SNAPSHOTS = 20


def stats(spark, table: str) -> dict:
    files = spark.sql(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {table}.files").first()
    snaps = spark.sql(f"SELECT count(*) n FROM {table}.snapshots").first()
    return {"data_files": files.n, "size_mb": round(files.b / 1_048_576, 2), "snapshots": snaps.n}


def maintain(spark, table: str) -> None:
    ident = table.removeprefix(f"{c.CATALOG}.")
    before = stats(spark, table)
    expire_before = (datetime.now(timezone.utc) - timedelta(hours=SNAPSHOT_RETENTION_HOURS)).strftime("%Y-%m-%d %H:%M:%S")

    rewritten = spark.sql(f"""
        CALL {c.CATALOG}.system.rewrite_data_files(
            table => '{ident}',
            options => map(
                'min-input-files', '5',
                'target-file-size-bytes', '134217728',
                'partial-progress.enabled', 'true'
            )
        )""").first()
    expired = spark.sql(f"""
        CALL {c.CATALOG}.system.expire_snapshots(
            table => '{ident}',
            older_than => TIMESTAMP '{expire_before}',
            retain_last => {RETAIN_LAST_SNAPSHOTS}
        )""").first()
    spark.sql(f"CALL {c.CATALOG}.system.rewrite_manifests(table => '{ident}')")
    orphans = spark.sql(f"CALL {c.CATALOG}.system.remove_orphan_files(table => '{ident}')").count()

    after = stats(spark, table)
    print(
        f"[{table}] files {before['data_files']} -> {after['data_files']} | "
        f"snapshots {before['snapshots']} -> {after['snapshots']} | "
        f"rewritten_files={rewritten.rewritten_data_files_count} added_files={rewritten.added_data_files_count} | "
        f"expired_data_files={expired.deleted_data_files_count} orphans_removed={orphans}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default="all", help="fully qualified table name, or 'all'")
    args = parser.parse_args()

    spark = get_spark("iceberg-maintenance")
    for tbl in (c.ALL_TABLES if args.table == "all" else [args.table]):
        maintain(spark, tbl)
    spark.stop()
