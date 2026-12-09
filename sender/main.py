"""
Alert sender (PLACEHOLDER until Step 4): reads fraud-alerts and, for now, only logs what it sees.

Step 4 adds POST /alert for each alert and POST /submit after the detector's DETECTOR_DONE marker.
Poll loop follows ds3022 06_kafka/bluesky/bluesky-consumer.py.
"""

import json
import os
import traceback
from datetime import datetime

from quixstreams import Application

KAFKA_BROKER = os.environ["KAFKA_BROKER"]
WS_ENDPOINT = os.environ.get("WS_ENDPOINT", "practice")
ALERTS_TOPIC = "fraud-alerts"

os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/sender-{WS_ENDPOINT}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"


def log(msg):
    line = f"{datetime.now().strftime('%H:%M:%S')} [sender] {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a") as f:
        f.write(line + "\n")


def run():
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="alert-sender",
        auto_offset_reset="earliest",
    )
    # Declare the topic here too, so the sender doesn't fail if it starts before the detector creates it
    app.topic(ALERTS_TOPIC, value_serializer="json")
    log(f"started, waiting for messages on '{ALERTS_TOPIC}'")

    with app.get_consumer() as consumer:
        consumer.subscribe([ALERTS_TOPIC])
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error() is not None:
                log(f"Kafka error (will keep polling): {msg.error()}")
                continue
            value = json.loads(msg.value())
            log(f"got {value.get('type') or value.get('pattern')}: {json.dumps(value)}")
            consumer.store_offsets(msg)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log(traceback.format_exc())
        raise
