import json
from datetime import datetime
from decimal import Decimal

import pytest

from lakehouse import transforms as t

BASE = {
    "schema_version": 1, "txn_id": "t1", "card_id": "card_1", "customer_id": "cust_1",
    "merchant_id": "m_1", "merchant_name": "Shop", "merchant_category": "grocery",
    "amount": 100.0, "currency": "INR", "channel": "POS", "city": "Mumbai", "country": "IN",
    "event_time": "2026-12-02T10:00:05.123Z",
}
KAFKA_TS = datetime(2026, 12, 2, 10, 0, 6)


def bronze_rows(spark, payloads):
    rows = [(p, 0, i, KAFKA_TS, KAFKA_TS) for i, p in enumerate(payloads)]
    return spark.createDataFrame(rows, "payload string, kafka_partition int, kafka_offset long, kafka_ts timestamp, ingested_at timestamp")


def event(**overrides):
    e = dict(BASE, **overrides)
    return json.dumps({k: v for k, v in e.items() if v is not ...})


@pytest.mark.parametrize("payload, expected", [
    (event(), None),
    ('{"txn_id": "t1", "amount": ', "malformed_json"),
    (event(schema_version=2), "unsupported_schema_version"),
    (event(txn_id=None), "missing_txn_id"),
    (event(card_id=None), "missing_card_id"),
    (event(amount=...), "missing_amount"),
    (event(amount=-5.0), "non_positive_amount"),
    (event(amount=0), "non_positive_amount"),
    (event(currency="XXX"), "unsupported_currency"),
    (event(event_time="yesterday"), "invalid_event_time"),
])
def test_validation_reason(spark, payload, expected):
    row = t.parse_and_validate(bronze_rows(spark, [payload])).first()
    assert row.dq_error == expected


def test_amount_converted_to_inr(spark):
    row = t.parse_and_validate(bronze_rows(spark, [event(amount=10.5, currency="USD")])).first()
    assert row.amount_inr == Decimal("892.50")
    assert row.event_ts == datetime(2026, 12, 2, 10, 0, 5, 123000)


def test_silver_and_quarantine_split(spark):
    validated = t.parse_and_validate(bronze_rows(spark, [event(), event(txn_id="t2", amount=-1.0), "not json"]))
    silver = t.to_silver(validated).collect()
    quarantine = t.to_quarantine(validated).collect()
    assert [r.txn_id for r in silver] == ["t1"]
    assert sorted(r.error_reason for r in quarantine) == ["malformed_json", "non_positive_amount"]
    assert silver[0].is_high_value is False


def test_dedupe_keeps_first_kafka_position(spark):
    validated = t.parse_and_validate(bronze_rows(spark, [event(amount=1.0), event(amount=2.0), event(txn_id="t2")]))
    rows = t.dedupe_within_batch(t.to_silver(validated)).orderBy("txn_id").collect()
    assert [(r.txn_id, r.amount) for r in rows] == [("t1", Decimal("1.00")), ("t2", Decimal("100.00"))]


def _silver(spark, events):
    validated = t.parse_and_validate(bronze_rows(spark, [json.dumps(dict(BASE, **e)) for e in events]))
    return t.to_silver(validated)


def test_category_spend_windows(spark):
    df = _silver(spark, [
        {"txn_id": "a", "event_time": "2026-12-02T10:00:10Z", "amount": 100.0},
        {"txn_id": "b", "event_time": "2026-12-02T10:00:50Z", "amount": 300.0, "channel": "ONLINE"},
        {"txn_id": "c", "event_time": "2026-12-02T10:01:10Z", "amount": 50.0},
    ])
    rows = t.category_spend(df).orderBy("window_start").collect()
    assert [(r.txn_count, r.total_amount_inr, r.online_txn_count) for r in rows] == [
        (2, Decimal("400.00"), 1), (1, Decimal("50.00"), 0)]


def test_fraud_rules(spark):
    burst = [{"txn_id": f"f{i}", "card_id": "card_fraud", "event_time": f"2026-12-02T10:00:{i * 3:02d}Z",
              "country": "GB" if i % 2 else "IN", "currency": "INR", "amount": 20000.0} for i in range(6)]
    normal = [{"txn_id": "n1", "card_id": "card_ok", "event_time": "2026-12-02T10:00:30Z"}]
    alerts = {r.card_id: r for r in t.fraud_alerts(t.card_activity(_silver(spark, burst + normal))).collect()}

    assert set(alerts) == {"card_fraud"}
    alert = alerts["card_fraud"]
    assert set(alert.alert_reasons) == {"velocity", "multi_country", "high_spend"}
    assert alert.risk_score == 3
    assert alert.countries == ["GB", "IN"]
