"""
Alert output for the detectors: writes each alert to the fraud-alerts topic and keeps running counts.

The detectors never talk to the grader. They only write here; the separate sender service
reads fraud-alerts and POSTs to the grader (so alerts pass through Kafka, not memory).
Producer setup adapted from producer/main.py (itself from ds3022 06_kafka/bluesky/bluesky-producer.py).
"""

import json

from quixstreams.models import TopicConfig

ALERTS_TOPIC = "fraud-alerts"
ALERTS_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same reasoning as the swipes topic

# Running totals, read by the metrics reporter in main.py
alert_counts = {
    "impossible_travel": 0,
    "card_testing": 0,
    "test_then_cashout": 0,
    "merchant_burst": 0,
}

_producer = None


def setup(app):
    """Create the fraud-alerts topic (1 partition) and a producer for it."""
    global _producer
    app.topic(
        name=ALERTS_TOPIC,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=1,      # one sender reads it, so one partition keeps alerts in order
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(ALERTS_RETENTION_MS)},
        ),
    )
    _producer = app.get_producer()  # one producer for the life of the process


def send_alert(alert):
    """Write one alert dict to fraud-alerts. Key is the card or merchant it is about."""
    key = alert.get("card_id") or alert.get("merchant_id")
    _producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))
    _producer.poll(0)  # serve delivery callbacks without waiting
    alert_counts[alert["pattern"]] += 1


def send_marker(msg):
    """Write a control message (e.g. end of round) to fraud-alerts, then wait until it is stored."""
    _producer.produce(topic=ALERTS_TOPIC, key=None, value=json.dumps(msg))
    _producer.flush(timeout=30)


def close():
    """Flush anything still buffered before the process exits."""
    if _producer is not None:
        _producer.flush(timeout=30)
