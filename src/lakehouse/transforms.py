"""Pure DataFrame transformations used by the streaming and batch jobs.

Everything here works on both batch and streaming DataFrames, so it can be unit tested
with small in-memory DataFrames (see tests/test_transforms.py).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.schemas import TRANSACTION_EVENT


# --------------------------------------------------------------------------- bronze
def kafka_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Keep the raw payload exactly as received, plus Kafka lineage columns."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingested_at"),
    )


# --------------------------------------------------------------------------- silver
def _fx_rate(currency: Column) -> Column:
    expr = F.lit(None).cast("decimal(10,4)")
    for code, rate in config.SUPPORTED_CURRENCIES.items():
        expr = F.when(currency == code, F.lit(rate).cast("decimal(10,4)")).otherwise(expr)
    return expr


def parse_and_validate(bronze_df: DataFrame) -> DataFrame:
    """Parse JSON payloads and attach a `dq_error` column (null when the row is valid).

    The first failing rule wins, so every bad record gets exactly one clear reason.
    """
    parsed = bronze_df.withColumn(
        "e", F.from_json("payload", TRANSACTION_EVENT, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"})
    )
    e = F.col("e")
    event_ts = F.to_timestamp(e["event_time"])
    supported = list(config.SUPPORTED_CURRENCIES)

    dq_error = (
        F.when(e.isNull() | e["_corrupt_record"].isNotNull(), "malformed_json")
        .when(~e["schema_version"].isin(config.SUPPORTED_SCHEMA_VERSIONS) | e["schema_version"].isNull(), "unsupported_schema_version")
        .when(e["txn_id"].isNull(), "missing_txn_id")
        .when(e["card_id"].isNull(), "missing_card_id")
        .when(e["amount"].isNull(), "missing_amount")
        .when(e["amount"] <= 0, "non_positive_amount")
        .when(~e["currency"].isin(supported) | e["currency"].isNull(), "unsupported_currency")
        .when(event_ts.isNull(), "invalid_event_time")
    )

    amount = e["amount"].cast("decimal(14,2)")
    return parsed.select(
        e["txn_id"].alias("txn_id"),
        e["card_id"].alias("card_id"),
        e["customer_id"].alias("customer_id"),
        e["merchant_id"].alias("merchant_id"),
        e["merchant_name"].alias("merchant_name"),
        e["merchant_category"].alias("merchant_category"),
        amount.alias("amount"),
        e["currency"].alias("currency"),
        (amount * _fx_rate(e["currency"])).cast("decimal(16,2)").alias("amount_inr"),
        e["channel"].alias("channel"),
        e["city"].alias("city"),
        e["country"].alias("country"),
        event_ts.alias("event_ts"),
        "payload", "kafka_partition", "kafka_offset", "kafka_ts", "ingested_at",
        dq_error.alias("dq_error"),
    )


def to_silver(validated_df: DataFrame) -> DataFrame:
    """Valid rows, shaped for the silver table."""
    return validated_df.where(F.col("dq_error").isNull()).select(
        "txn_id", "card_id", "customer_id", "merchant_id", "merchant_name", "merchant_category",
        "amount", "currency", "amount_inr", "channel", "city", "country", "event_ts",
        (F.col("amount_inr") >= config.HIGH_VALUE_INR).alias("is_high_value"),
        "kafka_partition", "kafka_offset", "ingested_at",
        F.current_timestamp().alias("processed_at"),
    )


def to_quarantine(validated_df: DataFrame) -> DataFrame:
    """Invalid rows with the reason, the raw payload and Kafka lineage for replay/debugging."""
    return validated_df.where(F.col("dq_error").isNotNull()).select(
        "kafka_partition", "kafka_offset", "kafka_ts", "payload",
        F.col("dq_error").alias("error_reason"),
        "ingested_at",
        F.current_timestamp().alias("quarantined_at"),
    )


def dedupe_within_batch(silver_df: DataFrame) -> DataFrame:
    """Keep the first copy of each txn_id (lowest Kafka position) inside one micro-batch.

    Duplicates across micro-batches are handled by the MERGE into the silver table.
    """
    w = Window.partitionBy("txn_id").orderBy("kafka_partition", "kafka_offset")
    return silver_df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------- gold
def category_spend(silver_df: DataFrame, window: str = config.SPEND_WINDOW) -> DataFrame:
    return (
        silver_df.groupBy(F.window("event_ts", window), "merchant_category")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount_inr").cast("decimal(18,2)").alias("total_amount_inr"),
            F.avg("amount_inr").cast("decimal(16,2)").alias("avg_amount_inr"),
            F.sum(F.when(F.col("channel") == "ONLINE", 1).otherwise(0)).alias("online_txn_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "merchant_category", "txn_count", "total_amount_inr", "avg_amount_inr", "online_txn_count",
        )
    )


def card_activity(silver_df: DataFrame, window: str = config.FRAUD_WINDOW) -> DataFrame:
    """Per-card activity in tumbling windows (input for fraud rules)."""
    return (
        silver_df.groupBy(F.window("event_ts", window), "card_id", "customer_id")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount_inr").cast("decimal(18,2)").alias("total_amount_inr"),
            F.size(F.collect_set("country")).alias("country_count"),
            F.size(F.collect_set("merchant_id")).alias("merchant_count"),
            F.array_sort(F.collect_set("country")).alias("countries"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "card_id", "customer_id", "txn_count", "total_amount_inr",
            "country_count", "merchant_count", "countries",
        )
    )


def fraud_alerts(activity_df: DataFrame) -> DataFrame:
    """Apply simple, explainable fraud rules; one row per suspicious card-window."""
    reasons = F.array_compact(F.array(
        F.when(F.col("txn_count") >= config.FRAUD_MIN_TXN_COUNT, F.lit("velocity")),
        F.when(F.col("country_count") >= config.FRAUD_MIN_COUNTRIES, F.lit("multi_country")),
        F.when(F.col("total_amount_inr") >= config.FRAUD_MIN_TOTAL_INR, F.lit("high_spend")),
    ))
    return (
        activity_df.withColumn("alert_reasons", reasons)
        .where(F.size("alert_reasons") > 0)
        .withColumn("risk_score", F.size("alert_reasons"))
        .withColumn("alert_id", F.sha2(F.concat_ws("|", "card_id", F.col("window_start").cast("string")), 256))
        .withColumn("created_at", F.current_timestamp())
    )
