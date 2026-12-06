"""Continuous medallion pipeline: Kafka -> bronze -> silver -> gold, all Apache Iceberg.

Four Structured Streaming queries share one Spark application:

  bronze   Kafka topic              -> bronze.card_transactions_raw         (append, raw payload)
  silver   bronze (Iceberg stream)  -> silver.card_transactions              (validate, dedupe, MERGE)
                                    -> silver.card_transactions_quarantine   (bad records + reason)
  spend    silver (Iceberg stream)  -> gold.merchant_category_spend_1m       (1-min windows, watermark)
  alerts   silver (Iceberg stream)  -> gold.fraud_alerts                     (2-min windows, rules)

Each query has its own checkpoint, so it restarts exactly where it stopped.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from lakehouse import config as c
from lakehouse import transforms as t
from lakehouse.spark import get_spark
from lakehouse.tables import create_all


def start_bronze(spark: SparkSession):
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", c.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", c.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", c.MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        t.kafka_to_bronze(kafka).writeStream.format("iceberg")
        .queryName("bronze_ingest")
        .outputMode("append")
        .trigger(processingTime=c.BRONZE_TRIGGER)
        .option("checkpointLocation", f"{c.CHECKPOINT_ROOT}/bronze")
        .option("fanout-enabled", "true")
        .toTable(c.BRONZE_RAW)
    )


def write_silver_batch(batch: DataFrame, batch_id: int) -> None:
    """foreachBatch sink: idempotent, so a replayed micro-batch never creates duplicates."""
    spark = batch.sparkSession
    validated = t.parse_and_validate(batch).persist()

    good = t.dedupe_within_batch(t.to_silver(validated))
    good.createOrReplaceTempView("silver_batch")
    spark.sql(f"""
        MERGE INTO {c.SILVER_TXN} AS tgt
        USING silver_batch AS src
        ON tgt.txn_id = src.txn_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    t.to_quarantine(validated).createOrReplaceTempView("quarantine_batch")
    spark.sql(f"""
        MERGE INTO {c.SILVER_QUARANTINE} AS tgt
        USING quarantine_batch AS src
        ON tgt.kafka_partition = src.kafka_partition AND tgt.kafka_offset = src.kafka_offset
        WHEN NOT MATCHED THEN INSERT *
    """)
    validated.unpersist()


def start_silver(spark: SparkSession):
    bronze = (
        spark.readStream.format("iceberg")
        .option("streaming-max-files-per-micro-batch", "200")
        .load(c.BRONZE_RAW)
    )
    return (
        bronze.writeStream.queryName("silver_transform")
        .foreachBatch(write_silver_batch)
        .trigger(processingTime=c.SILVER_TRIGGER)
        .option("checkpointLocation", f"{c.CHECKPOINT_ROOT}/silver")
        .start()
    )


def _silver_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("iceberg")
        # MERGE commits that only insert are appends; skip anything else (e.g. compaction).
        .option("streaming-skip-overwrite-snapshots", "true")
        .option("streaming-skip-delete-snapshots", "true")
        .load(c.SILVER_TXN)
        .withWatermark("event_ts", c.EVENT_TIME_WATERMARK)
    )


def start_gold(spark: SparkSession):
    spend = (
        t.category_spend(_silver_stream(spark)).writeStream.format("iceberg")
        .queryName("gold_category_spend")
        .outputMode("append")
        .trigger(processingTime=c.GOLD_TRIGGER)
        .option("checkpointLocation", f"{c.CHECKPOINT_ROOT}/gold_category_spend")
        .toTable(c.GOLD_CATEGORY_SPEND)
    )
    alerts = (
        t.fraud_alerts(t.card_activity(_silver_stream(spark))).writeStream.format("iceberg")
        .queryName("gold_fraud_alerts")
        .outputMode("append")
        .trigger(processingTime=c.GOLD_TRIGGER)
        .option("checkpointLocation", f"{c.CHECKPOINT_ROOT}/gold_fraud_alerts")
        .toTable(c.GOLD_FRAUD_ALERTS)
    )
    return spend, alerts


if __name__ == "__main__":
    spark = get_spark("card-transactions-streaming")
    create_all(spark)  # no-op when tables exist
    queries = [start_bronze(spark), start_silver(spark), *start_gold(spark)]
    for q in queries:
        print(f"started query {q.name} ({q.id})")
    spark.streams.awaitAnyTermination()
