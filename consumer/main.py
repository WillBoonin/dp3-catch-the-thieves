"""
Detector service: reads every message from the swipes topic, drops duplicates, and passes each
swipe or note to the detectors (detectors.py), which write alerts to fraud-alerts (alerts.py).

Poll loop follows ds3022 06_kafka/bluesky/bluesky-consumer.py (poll -> json.loads -> store_offsets).
Redis connection and TTLs follow ds3022 07_redis/basics.py.
Offsets are auto-committed in the background every few seconds (batched), not after every message.

A metrics line is logged every 10 seconds to logs/consumer-<endpoint>-<time>.log (Canvas Part B).
"""

import json
import os
import threading
import time
import traceback
from datetime import datetime

import redis
from quixstreams import Application

import alerts
import detectors

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
WS_ENDPOINT = os.environ.get("WS_ENDPOINT", "practice")

SWIPES_TOPIC = "swipes"
REPORT_EVERY = 10  # seconds between metrics log lines

# Redis TTLs are in REAL seconds, while the detectors work in SIMULATED time (event_time).
# A whole round takes ~19 real minutes, so ROUND_TTL lets round-level keys outlive the round
# but disappear before the next one. History *inside* the round is trimmed by event_time in the
# detectors themselves; the TTLs are only a safety net so nothing grows forever.
ROUND_TTL = 25 * 60
# A duplicate always arrives within 5 simulated seconds of the original, which is well under
# 1 real second even at the slowest point of the round. 2 real minutes is plenty of margin.
DEDUP_TTL = 120

# Running totals, read by the reporter thread (each counter has a single writer, so no lock)
stats = {"processed": 0, "swipes": 0, "notes": 0, "duplicates": 0}

os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/consumer-{WS_ENDPOINT}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [consumer] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def metrics_line():
    counts = " ".join(f"{p}={n}" for p, n in alerts.alert_counts.items())
    return (f"processed={stats['processed']} swipes={stats['swipes']} notes={stats['notes']} "
            f"duplicates={stats['duplicates']} alerts_total={sum(alerts.alert_counts.values())} {counts}")


def reporter():
    """Log running totals every REPORT_EVERY seconds."""
    while True:
        time.sleep(REPORT_EVERY)
        log(metrics_line())


# ---------- message handlers ----------

def is_duplicate(r, txn_id):
    """True if this txn_id was already seen. SET NX only succeeds for the first copy."""
    first_time = r.set(f"seen:{txn_id}", 1, nx=True, ex=DEDUP_TTL)
    return not first_time


def handle_bos(r, msg):
    """Start of round: remember round_id and the venue events (used by pattern 4)."""
    round_id = msg["round_id"]
    r.set("round:id", round_id, ex=ROUND_TTL)
    r.set("round:venue_events", json.dumps(msg.get("venue_events", [])), ex=ROUND_TTL)
    detectors.start_round(msg)
    log(f"BOS round_id={round_id} sim_date={msg.get('sim_date')} "
        f"venue_events={len(msg.get('venue_events', []))}")
    return round_id


def handle_swipe(r, swipe, round_id):
    stats["swipes"] += 1
    if is_duplicate(r, swipe["txn_id"]):
        stats["duplicates"] += 1
        return
    detectors.detect_card_testing(r, swipe, round_id)   # also stores tiny swipes used by pattern 3
    detectors.detect_travel(r, swipe, round_id)
    detectors.detect_cashout(r, swipe, round_id)
    detectors.detect_merchant_burst(r, swipe, round_id)
    detectors.advance_clock(r, swipe, round_id)


def handle_eos(r, msg, round_id):
    """End of round: every event has arrived. Decide anything pending, then tell the sender."""
    detectors.flush_at_eos(r, round_id)
    log(f"EOS {json.dumps(msg)}")
    log(f"final: {metrics_line()}")
    # Step 4: this marker tells the sender that the detector is finished with this round.
    alerts.send_marker({
        "type": "DETECTOR_DONE",
        "round_id": round_id,
        "events_received": msg.get("events_received"),
        "total_events": msg.get("total_events"),
        "alerts_total": sum(alerts.alert_counts.values()),
    })


# ---------- main loop ----------

def run():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()

    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",  # read the round from its first message
    )
    alerts.setup(app)
    threading.Thread(target=reporter, daemon=True).start()

    round_id = r.get("round:id")  # picks the round back up if this container restarts mid-round
    if round_id and r.get("round:venue_events"):
        detectors.start_round({"venue_events": json.loads(r.get("round:venue_events"))})
    log(f"started, waiting for messages on '{SWIPES_TOPIC}'")

    with app.get_consumer() as consumer:
        consumer.subscribe([SWIPES_TOPIC])
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error() is not None:
                raise Exception(msg.error())

            value = json.loads(msg.value())
            msg_type = value.get("type")

            if msg_type == "swipe":
                handle_swipe(r, value, round_id)
            elif msg_type == "cardholder_note":
                stats["notes"] += 1
                detectors.handle_note(r, value, round_id)
            elif msg_type == "BOS":
                round_id = handle_bos(r, value)
            elif msg_type == "EOS":
                handle_eos(r, value, round_id)

            stats["processed"] += 1
            consumer.store_offsets(msg)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log(traceback.format_exc())
        raise
    finally:
        alerts.close()
