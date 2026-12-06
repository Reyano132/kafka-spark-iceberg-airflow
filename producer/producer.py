"""Publishes synthetic card transactions to Kafka at a steady rate."""

from __future__ import annotations

import logging
import os
import signal
import time

from confluent_kafka import KafkaException, Producer

from generator import GeneratorConfig, TransactionGenerator

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.getenv("KAFKA_TOPIC", "card-transactions")
RATE = float(os.getenv("EVENTS_PER_SECOND", "20"))

running = True


def _stop(*_):
    global running
    running = False


def main() -> None:
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,   # no broker-side duplicates on retry
        "acks": "all",
        "linger.ms": 50,
        "compression.type": "zstd",
    })
    gen = TransactionGenerator(GeneratorConfig())
    errors = 0

    def on_delivery(err, _msg):
        nonlocal errors
        if err:
            errors += 1
            log.warning("delivery failed: %s", err)

    log.info("producing to %s/%s at %.0f events/s", BOOTSTRAP, TOPIC, RATE)
    sent, last_report, interval = 0, time.monotonic(), 1.0 / RATE
    next_send = time.monotonic()
    while running:
        key, payload = gen.next()
        try:
            producer.produce(TOPIC, key=key, value=payload, on_delivery=on_delivery)
        except BufferError:
            producer.poll(0.5)
            continue
        except KafkaException as exc:
            log.error("produce error: %s", exc)
            time.sleep(1)
            continue
        sent += 1
        producer.poll(0)

        next_send += interval
        sleep_for = next_send - time.monotonic()
        if sleep_for > 0:
            time.sleep(sleep_for)
        if time.monotonic() - last_report >= 30:
            log.info("sent=%d delivery_errors=%d", sent, errors)
            last_report = time.monotonic()

    log.info("flushing %d queued messages", len(producer))
    producer.flush(10)


if __name__ == "__main__":
    main()
