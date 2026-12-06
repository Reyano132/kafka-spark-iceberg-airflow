"""Synthetic card-transaction generator.

Pure Python (no Kafka dependency) so it can be unit tested. Besides normal traffic it
deliberately produces the messy data a real pipeline has to handle:

* duplicates       - the same event re-sent (at-least-once producers do this)
* late events      - event_time minutes behind the wall clock
* malformed events - missing fields, negative amounts, unknown currency, broken JSON
* fraud bursts     - one card used many times within seconds across several countries
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

CATEGORIES = {
    # category: (median amount in INR, channel weights POS/ONLINE/ATM)
    "grocery": (900, (0.85, 0.15, 0.0)),
    "fuel": (2200, (1.0, 0.0, 0.0)),
    "restaurants": (1300, (0.7, 0.3, 0.0)),
    "electronics": (14000, (0.4, 0.6, 0.0)),
    "travel": (9000, (0.1, 0.9, 0.0)),
    "online_retail": (2500, (0.0, 1.0, 0.0)),
    "pharmacy": (700, (0.9, 0.1, 0.0)),
    "entertainment": (800, (0.3, 0.7, 0.0)),
    "atm_withdrawal": (4000, (0.0, 0.0, 1.0)),
}
CHANNELS = ("POS", "ONLINE", "ATM")
CITIES = [
    ("Mumbai", "IN"), ("Pune", "IN"), ("Bengaluru", "IN"), ("Delhi", "IN"),
    ("Hyderabad", "IN"), ("Chennai", "IN"), ("Ahmedabad", "IN"), ("Kolkata", "IN"),
]
FOREIGN_CITIES = [("London", "GB"), ("Dubai", "AE"), ("Singapore", "SG"), ("New York", "US")]
FX_FOR_COUNTRY = {"IN": "INR", "GB": "GBP", "AE": "AED", "SG": "SGD", "US": "USD"}
INR_PER_UNIT = {"INR": 1.0, "GBP": 110.0, "AED": 23.0, "SGD": 65.0, "USD": 85.0}


@dataclass(frozen=True)
class Card:
    card_id: str
    customer_id: str
    home_city: str
    home_country: str


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    name: str
    category: str


@dataclass
class GeneratorConfig:
    num_cards: int = 5000
    num_merchants: int = 300
    duplicate_rate: float = 0.02
    late_rate: float = 0.03
    malformed_rate: float = 0.015
    fraud_burst_every_n: int = 400  # roughly one fraud burst per N normal events
    seed: int | None = None


class TransactionGenerator:
    def __init__(self, config: GeneratorConfig | None = None):
        self.cfg = config or GeneratorConfig()
        self.rng = random.Random(self.cfg.seed)
        self.cards = [self._new_card(i) for i in range(self.cfg.num_cards)]
        self.merchants = [self._new_merchant(i) for i in range(self.cfg.num_merchants)]
        self._last_event: dict | None = None
        self._pending: list[tuple[str, str]] = []  # queued (key, payload) for bursts

    # ------------------------------------------------------------------ setup
    def _new_card(self, i: int) -> Card:
        city, country = self.rng.choice(CITIES)
        return Card(f"card_{i:05d}", f"cust_{i // 2:05d}", city, country)

    def _new_merchant(self, i: int) -> Merchant:
        category = self.rng.choice(list(CATEGORIES))
        return Merchant(f"m_{i:04d}", f"{category.replace('_', ' ').title()} Store {i}", category)

    # ------------------------------------------------------------------ events
    def _amount(self, category: str, currency: str) -> float:
        median_inr = CATEGORIES[category][0]
        inr = self.rng.lognormvariate(0, 0.6) * median_inr
        return round(max(inr / INR_PER_UNIT[currency], 1.0), 2)

    def _channel(self, category: str) -> str:
        return self.rng.choices(CHANNELS, weights=CATEGORIES[category][1])[0]

    def make_event(self, card: Card, merchant: Merchant, now: datetime,
                   city: str | None = None, country: str | None = None) -> dict:
        city = city or card.home_city
        country = country or card.home_country
        currency = FX_FOR_COUNTRY[country]
        return {
            "schema_version": 1,
            "txn_id": str(uuid.UUID(int=self.rng.getrandbits(128))),
            "card_id": card.card_id,
            "customer_id": card.customer_id,
            "merchant_id": merchant.merchant_id,
            "merchant_name": merchant.name,
            "merchant_category": merchant.category,
            "amount": self._amount(merchant.category, currency),
            "currency": currency,
            "channel": self._channel(merchant.category),
            "city": city,
            "country": country,
            "event_time": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }

    def _malform(self, event: dict) -> str:
        kind = self.rng.choice(["missing_amount", "negative_amount", "bad_currency", "missing_card", "not_json"])
        if kind == "not_json":
            return '{"txn_id": "' + event["txn_id"] + '", "amount": '  # truncated payload
        event = dict(event)
        if kind == "missing_amount":
            event.pop("amount")
        elif kind == "negative_amount":
            event["amount"] = -abs(event["amount"])
        elif kind == "bad_currency":
            event["currency"] = "XXX"
        elif kind == "missing_card":
            event["card_id"] = None
        return json.dumps(event)

    def _fraud_burst(self, now: datetime) -> list[tuple[str, str]]:
        """6-8 high-value online/electronics transactions within ~20s from several countries."""
        card = self.rng.choice(self.cards)
        risky = [m for m in self.merchants if m.category in ("electronics", "online_retail", "travel")]
        burst = []
        for i in range(self.rng.randint(6, 8)):
            city, country = self.rng.choice(FOREIGN_CITIES + [(card.home_city, card.home_country)])
            event = self.make_event(card, self.rng.choice(risky), now + timedelta(seconds=i * 3), city, country)
            burst.append((card.card_id, json.dumps(event)))
        return burst

    def next(self, now: datetime | None = None) -> tuple[str, str]:
        """Return the next (kafka_key, json_payload)."""
        now = now or datetime.now(timezone.utc)
        if self._pending:
            return self._pending.pop(0)

        roll = self.rng.random()
        if self._last_event and roll < self.cfg.duplicate_rate:
            return self._last_event["card_id"] or "unknown", json.dumps(self._last_event)

        if self.rng.randrange(self.cfg.fraud_burst_every_n) == 0:
            self._pending = self._fraud_burst(now)
            return self._pending.pop(0)

        card = self.rng.choice(self.cards)
        event = self.make_event(card, self.rng.choice(self.merchants), now)
        if self.rng.random() < self.cfg.late_rate:
            late = now - timedelta(seconds=self.rng.randint(60, 240))
            event["event_time"] = late.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        if self.rng.random() < self.cfg.malformed_rate:
            return card.card_id, self._malform(event)

        self._last_event = event
        return card.card_id, json.dumps(event)
