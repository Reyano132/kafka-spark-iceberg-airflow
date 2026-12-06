"""Central place for table names, topics and pipeline settings."""

import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "card-transactions")
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "/checkpoints")

CATALOG = "lake"
BRONZE_RAW = f"{CATALOG}.bronze.card_transactions_raw"
SILVER_TXN = f"{CATALOG}.silver.card_transactions"
SILVER_QUARANTINE = f"{CATALOG}.silver.card_transactions_quarantine"
GOLD_CATEGORY_SPEND = f"{CATALOG}.gold.merchant_category_spend_1m"
GOLD_FRAUD_ALERTS = f"{CATALOG}.gold.fraud_alerts"
GOLD_DAILY_CARD = f"{CATALOG}.gold.daily_card_summary"
AUDIT_DQ = f"{CATALOG}.audit.dq_results"

ALL_TABLES = [
    BRONZE_RAW, SILVER_TXN, SILVER_QUARANTINE,
    GOLD_CATEGORY_SPEND, GOLD_FRAUD_ALERTS, GOLD_DAILY_CARD, AUDIT_DQ,
]

# Streaming behaviour
BRONZE_TRIGGER = "10 seconds"
SILVER_TRIGGER = "15 seconds"
GOLD_TRIGGER = "30 seconds"
MAX_OFFSETS_PER_TRIGGER = 5000
EVENT_TIME_WATERMARK = "3 minutes"   # how late an event may arrive and still count in gold windows
SPEND_WINDOW = "1 minute"
FRAUD_WINDOW = "2 minutes"

# Business rules
SUPPORTED_CURRENCIES = {"INR": 1.0, "USD": 85.0, "GBP": 110.0, "AED": 23.0, "SGD": 65.0}
SUPPORTED_SCHEMA_VERSIONS = [1]
HIGH_VALUE_INR = 50_000
FRAUD_MIN_TXN_COUNT = 6
FRAUD_MIN_COUNTRIES = 2
FRAUD_MIN_TOTAL_INR = 100_000
