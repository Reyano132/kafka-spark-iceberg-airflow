import json
from collections import Counter
from datetime import datetime, timezone

from generator import GeneratorConfig, TransactionGenerator

NOW = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
REQUIRED = {"schema_version", "txn_id", "card_id", "amount", "currency", "event_time", "merchant_category"}


def _events(n=5000, **cfg):
    gen = TransactionGenerator(GeneratorConfig(seed=42, **cfg))
    return [gen.next(NOW) for _ in range(n)]


def test_same_seed_same_stream():
    assert _events(200) == _events(200)


def test_clean_events_have_contract_fields():
    events = _events(300, duplicate_rate=0, late_rate=0, malformed_rate=0, fraud_burst_every_n=10**9)
    for key, payload in events:
        e = json.loads(payload)
        assert REQUIRED <= e.keys()
        assert key == e["card_id"]
        assert e["amount"] > 0


def test_messy_data_is_injected():
    payloads = [p for _, p in _events()]
    txn_ids = Counter()
    broken = 0
    for p in payloads:
        try:
            txn_ids[json.loads(p)["txn_id"]] += 1
        except (json.JSONDecodeError, KeyError):
            broken += 1
    assert broken > 0, "expected some unparseable payloads"
    assert any(c > 1 for c in txn_ids.values()), "expected duplicate txn_ids"


def test_fraud_burst_shape():
    gen = TransactionGenerator(GeneratorConfig(seed=7))
    burst = gen._fraud_burst(NOW)
    events = [json.loads(p) for _, p in burst]
    assert 6 <= len(events) <= 8
    assert len({e["card_id"] for e in events}) == 1
    assert all(e["merchant_category"] in {"electronics", "online_retail", "travel"} for e in events)
