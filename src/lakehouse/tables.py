"""Iceberg DDL. Idempotent: safe to run on every start-up."""

from pyspark.sql import SparkSession

from lakehouse import config as c

# Streaming commits every few seconds create many metadata files; keep only the recent ones.
COMMON_PROPS = """
    'format-version' = '2',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '50',
    'write.parquet.compression-codec' = 'zstd'
"""

DDL = {
    c.BRONZE_RAW: f"""
        CREATE TABLE IF NOT EXISTS {c.BRONZE_RAW} (
            kafka_key        STRING,
            payload          STRING,
            kafka_topic      STRING,
            kafka_partition  INT,
            kafka_offset     BIGINT,
            kafka_ts         TIMESTAMP,
            ingested_at      TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(kafka_ts))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    c.SILVER_TXN: f"""
        CREATE TABLE IF NOT EXISTS {c.SILVER_TXN} (
            txn_id            STRING,
            card_id           STRING,
            customer_id       STRING,
            merchant_id       STRING,
            merchant_name     STRING,
            merchant_category STRING,
            amount            DECIMAL(14,2),
            currency          STRING,
            amount_inr        DECIMAL(16,2),
            channel           STRING,
            city              STRING,
            country           STRING,
            event_ts          TIMESTAMP,
            is_high_value     BOOLEAN,
            kafka_partition   INT,
            kafka_offset      BIGINT,
            ingested_at       TIMESTAMP,
            processed_at      TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(event_ts), bucket(8, card_id))
        TBLPROPERTIES ({COMMON_PROPS}, 'write.distribution-mode' = 'hash')
    """,
    c.SILVER_QUARANTINE: f"""
        CREATE TABLE IF NOT EXISTS {c.SILVER_QUARANTINE} (
            kafka_partition INT,
            kafka_offset    BIGINT,
            kafka_ts        TIMESTAMP,
            payload         STRING,
            error_reason    STRING,
            ingested_at     TIMESTAMP,
            quarantined_at  TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(kafka_ts))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    c.GOLD_CATEGORY_SPEND: f"""
        CREATE TABLE IF NOT EXISTS {c.GOLD_CATEGORY_SPEND} (
            window_start      TIMESTAMP,
            window_end        TIMESTAMP,
            merchant_category STRING,
            txn_count         BIGINT,
            total_amount_inr  DECIMAL(18,2),
            avg_amount_inr    DECIMAL(16,2),
            online_txn_count  BIGINT
        ) USING iceberg
        PARTITIONED BY (days(window_start))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    c.GOLD_FRAUD_ALERTS: f"""
        CREATE TABLE IF NOT EXISTS {c.GOLD_FRAUD_ALERTS} (
            window_start     TIMESTAMP,
            window_end       TIMESTAMP,
            card_id          STRING,
            customer_id      STRING,
            txn_count        BIGINT,
            total_amount_inr DECIMAL(18,2),
            country_count    INT,
            merchant_count   INT,
            countries        ARRAY<STRING>,
            alert_reasons    ARRAY<STRING>,
            risk_score       INT,
            alert_id         STRING,
            created_at       TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(window_start))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    c.GOLD_DAILY_CARD: f"""
        CREATE TABLE IF NOT EXISTS {c.GOLD_DAILY_CARD} (
            summary_date       DATE,
            card_id            STRING,
            customer_id        STRING,
            txn_count          BIGINT,
            total_amount_inr   DECIMAL(18,2),
            max_amount_inr     DECIMAL(16,2),
            online_share       DECIMAL(5,4),
            merchant_count     INT,
            country_count      INT,
            high_value_count   BIGINT,
            fraud_alert_count  BIGINT,
            updated_at         TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (summary_date)
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    c.AUDIT_DQ: f"""
        CREATE TABLE IF NOT EXISTS {c.AUDIT_DQ} (
            run_id         STRING,
            check_name     STRING,
            table_name     STRING,
            status         STRING,
            observed_value DOUBLE,
            threshold      DOUBLE,
            details        STRING,
            checked_at     TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(checked_at))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
}


def create_all(spark: SparkSession) -> None:
    for namespace in ("bronze", "silver", "gold", "audit"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {c.CATALOG}.{namespace}")
    for table, ddl in DDL.items():
        spark.sql(ddl)
        print(f"ready: {table}")
