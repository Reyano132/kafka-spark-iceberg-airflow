"""Daily per-card summary (batch), scheduled by Airflow.

Idempotent: re-running a date updates its rows, inserts new ones and deletes rows that no
longer exist, all in one atomic Iceberg MERGE commit.

Usage: spark-submit daily_card_summary.py --date 2026-12-02
"""

from __future__ import annotations

import argparse
from datetime import date

from lakehouse import config as c
from lakehouse.spark import get_spark

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD (UTC)")
    run_date = date.fromisoformat(parser.parse_args().date)

    spark = get_spark(f"daily-card-summary-{run_date}")
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW daily_src AS
        WITH txn AS (
            SELECT
                DATE '{run_date}'                                   AS summary_date,
                card_id,
                max(customer_id)                                     AS customer_id,
                count(*)                                             AS txn_count,
                sum(amount_inr)                                      AS total_amount_inr,
                max(amount_inr)                                      AS max_amount_inr,
                avg(CASE WHEN channel = 'ONLINE' THEN 1 ELSE 0 END)  AS online_share,
                count(DISTINCT merchant_id)                          AS merchant_count,
                count(DISTINCT country)                              AS country_count,
                count_if(is_high_value)                              AS high_value_count
            FROM {c.SILVER_TXN}
            WHERE event_ts >= TIMESTAMP '{run_date} 00:00:00'
              AND event_ts <  TIMESTAMP '{run_date} 00:00:00' + INTERVAL 1 DAY
            GROUP BY card_id
        ),
        alerts AS (
            SELECT card_id, count(*) AS fraud_alert_count
            FROM {c.GOLD_FRAUD_ALERTS}
            WHERE window_start >= TIMESTAMP '{run_date} 00:00:00'
              AND window_start <  TIMESTAMP '{run_date} 00:00:00' + INTERVAL 1 DAY
            GROUP BY card_id
        )
        SELECT t.summary_date, t.card_id, t.customer_id, t.txn_count,
               CAST(t.total_amount_inr AS DECIMAL(18,2)) AS total_amount_inr,
               CAST(t.max_amount_inr AS DECIMAL(16,2))   AS max_amount_inr,
               CAST(t.online_share AS DECIMAL(5,4))      AS online_share,
               CAST(t.merchant_count AS INT)             AS merchant_count,
               CAST(t.country_count AS INT)              AS country_count,
               t.high_value_count,
               coalesce(a.fraud_alert_count, 0)          AS fraud_alert_count,
               current_timestamp()                       AS updated_at
        FROM txn t LEFT JOIN alerts a USING (card_id)
    """)

    spark.sql(f"""
        MERGE INTO {c.GOLD_DAILY_CARD} AS tgt
        USING daily_src AS src
        ON tgt.summary_date = src.summary_date AND tgt.card_id = src.card_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND tgt.summary_date = DATE '{run_date}' THEN DELETE
    """)

    summary = spark.sql(f"""
        SELECT count(*) cards, sum(txn_count) txns, sum(fraud_alert_count) alerts
        FROM {c.GOLD_DAILY_CARD} WHERE summary_date = DATE '{run_date}'""").first()
    print(f"daily_card_summary {run_date}: cards={summary.cards} txns={summary.txns} alerts={summary.alerts}")
    spark.stop()
