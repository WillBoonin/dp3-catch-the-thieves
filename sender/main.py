"""
Alert sender and submitter: reads the fraud-alerts topic and talks to the grader.

- Each alert is POSTed to /alert as soon as it is read (alerts only count if they arrive on time).
- When the detector's DETECTOR_DONE marker arrives, the detector has already processed EOS and
  flushed all its alerts. fraud-alerts has one partition, so every alert written before the marker
  has already been read (and sent) by the time we see it. Then we POST /submit once.

HTTP session + retry logic adapted from the post() snippet in the project README (Submission section).
Poll loop follows ds3022 06_kafka/bluesky/bluesky-consumer.py.
"""

import json
import os
import threading
import time
import traceback
from datetime import datetime

import httpx
from quixstreams import Application

KAFKA_BROKER = os.environ["KAFKA_BROKER"]
GRADER_URL = os.environ.get("GRADER_URL", "http://8zbjmo41-data.pods.uvarc.io")
WS_ENDPOINT = os.environ.get("WS_ENDPOINT", "practice")
STUDENT_ID = os.environ["STUDENT_ID"]
ALERTS_TOPIC = "fraud-alerts"
REPORT_EVERY = 10  # seconds between metrics log lines

# Running totals (single writer each, read by the reporter thread)
stats = {"alerts_read": 0, "alerts_posted": 0, "alerts_failed": 0}

os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/sender-{WS_ENDPOINT}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [sender] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    while True:
        time.sleep(REPORT_EVERY)
        log(f"alerts_read={stats['alerts_read']} alerts_posted={stats['alerts_posted']} "
            f"alerts_failed={stats['alerts_failed']}")


# ---------- grader HTTP ----------

session = httpx.Client()  # one session for the whole run: reused connections take milliseconds
session.headers["Authorization"] = f"Bearer {os.environ['WS_TOKEN']}"  # never logged


def post(path, body, tries=5):
    """POST JSON to /alert or /submit, retrying on connection errors, timeouts and 5xx."""
    for i in range(tries):
        try:
            r = session.post(GRADER_URL + path, json=body, timeout=10)
            if r.status_code < 500:
                return r  # 200, or a 4xx to read and log
            log(f"{path} got HTTP {r.status_code}, retrying")
        except httpx.HTTPError as e:
            log(f"{path} failed ({type(e).__name__}: {e}), retrying")
        time.sleep(0.5 * (i + 1))
    return None


def send_alert(alert):
    """POST one alert. Retrying is safe: the grader stores a duplicate alert only once."""
    stats["alerts_read"] += 1
    r = post("/alert", alert)
    if r is not None and r.status_code == 200:
        stats["alerts_posted"] += 1
    else:
        stats["alerts_failed"] += 1
        detail = "no response" if r is None else f"HTTP {r.status_code}: {r.text[:200]}"
        log(f"ALERT NOT ACCEPTED ({detail}): {json.dumps(alert)}")


def submit(marker):
    """POST the final /submit. Production allows only one; a 409 on a retry means it already went through."""
    body = {
        "student_id": STUDENT_ID,
        "round_id": marker["round_id"],
        "events_received": marker["events_received"],
    }
    log(f"submitting {json.dumps(body)} (detector total_events={marker.get('total_events')}, "
        f"alerts_total={marker.get('alerts_total')}, posted={stats['alerts_posted']})")
    r = post("/submit", body)
    if r is None:
        log("SUBMIT FAILED: no response after retries")
    else:
        log(f"submit reply HTTP {r.status_code}: {r.text}")


# ---------- main loop ----------

def run():
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="alert-sender",
        auto_offset_reset="earliest",
    )
    # Declare the topic here too, so the sender doesn't fail if it starts before the detector creates it
    app.topic(ALERTS_TOPIC, value_serializer="json")
    threading.Thread(target=reporter, daemon=True).start()
    log(f"started, waiting for messages on '{ALERTS_TOPIC}', grader {GRADER_URL}")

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
            if value.get("type") == "DETECTOR_DONE":
                submit(value)
                log(f"done: alerts_read={stats['alerts_read']} alerts_posted={stats['alerts_posted']} "
                    f"alerts_failed={stats['alerts_failed']}")
            else:
                send_alert(value)
            consumer.store_offsets(msg)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log(traceback.format_exc())
        raise
