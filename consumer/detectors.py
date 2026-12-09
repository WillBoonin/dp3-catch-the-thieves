"""
Fraud detectors. Each function gets one (already de-duplicated) swipe and the Redis client,
and calls alerts.send_alert(...) when it finds fraud.

How late / out-of-order swipes are handled (both patterns):
  Each card's history is a Redis sorted set whose SCORE is the swipe's event_time in ms.
  A swipe that arrives late is simply inserted at its correct place in time, and we then look
  at its neighbours in event time (before AND after it), so it is judged exactly as if it had
  arrived on time. History older than HISTORY_MS (simulated time) before the newest swipe is trimmed.

Redis keys (all with a real-time safety TTL of KEY_TTL):
  tiny:<card_id>             sorted set, member "txn_id|event_time", tiny swipes (pattern 2)
  tiny_alerted:<card_id>     set of txn_ids already covered by a card-testing alert
  travel:<card_id>           sorted set, member "txn_id|lat|lon|event_time", in-person swipes (pattern 1)
  travel_alerted:<card_id>   exists once this card has had an impossible-travel alert this round

Redis calls for one swipe are sent together in one pipeline (one round trip), which is how the
detector keeps up with 500 msgs/sec. Sorted-set and pipeline use: redis-py docs; no course
reference covers sorted sets, so this part is new.
"""

import math
from datetime import datetime

import alerts

HISTORY_MS = 6 * 60 * 60 * 1000  # keep 6 simulated hours per card (flights + hours-late swipes)
KEY_TTL = 25 * 60                # real seconds: outlives one ~19-minute round, gone before the next

# Pattern 2: card testing
TINY_AMOUNT = 2.00               # "tiny" means amount < $2.00
CT_WINDOW_MS = 10 * 60 * 1000    # any 10-minute span of event time
CT_MIN_COUNT = 5                 # 5 or more tiny swipes in that span

# Pattern 1: impossible travel
MAX_SPEED_KMH = 900
EARTH_RADIUS_KM = 6371


def to_ms(event_time):
    """'2030-01-08T09:14:01.077Z' -> milliseconds since 1970 (the score used in the sorted sets)."""
    return int(datetime.fromisoformat(event_time.replace("Z", "+00:00")).timestamp() * 1000)


# ---------- Pattern 2: card testing ----------

def find_testing_window(swipes, t):
    """
    swipes: [(member, event_ms), ...] sorted by time, all tiny swipes within 10 min of t.
    Return the first 10-minute span that contains time t and holds CT_MIN_COUNT+ swipes
    (as a list of (member, event_ms)), or None. Only spans containing the new swipe can be new.
    """
    for i, (_, start) in enumerate(swipes):
        if start > t:
            break  # spans starting after the new swipe don't contain it
        window = [s for s in swipes[i:] if s[1] - start <= CT_WINDOW_MS]
        if window[-1][1] >= t and len(window) >= CT_MIN_COUNT:
            return window
    return None


def detect_card_testing(r, swipe, round_id):
    """Pattern 2: 5+ swipes under $2.00 on one card within any 10 minutes of event time."""
    if swipe["amount"] >= TINY_AMOUNT:
        return
    card = swipe["card_id"]
    t = to_ms(swipe["event_time"])
    key = f"tiny:{card}"
    alerted_key = f"tiny_alerted:{card}"

    pipe = r.pipeline()
    pipe.zadd(key, {f"{swipe['txn_id']}|{swipe['event_time']}": t})
    pipe.zremrangebyscore(key, "-inf", f"({t - HISTORY_MS}")  # trim history older than 6 sim hours
    pipe.expire(key, KEY_TTL)
    pipe.zrangebyscore(key, t - CT_WINDOW_MS, t + CT_WINDOW_MS, withscores=True)
    pipe.smembers(alerted_key)
    _, _, _, nearby, already_alerted = pipe.execute()

    window = find_testing_window(nearby, t)
    if window is None:
        return

    txn_ids = [member.split("|")[0] for member, _ in window]
    pipe = r.pipeline()
    pipe.sadd(alerted_key, *txn_ids)  # remember these txns, so the incident can grow without re-alerting
    pipe.expire(alerted_key, KEY_TTL)
    pipe.execute()

    if already_alerted.intersection(txn_ids):
        return  # overlaps a window we already alerted on: same incident, one alert only

    fifth_swipe_time = window[CT_MIN_COUNT - 1][0].split("|")[1]
    alerts.send_alert({
        "round_id": round_id,
        "pattern": "card_testing",
        "card_id": card,
        "txn_ids": txn_ids,
        "event_time": fifth_swipe_time,
    })


# ---------- Pattern 1: impossible travel ----------

def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km between two points (Earth radius 6371 km)."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def parse_travel(member, score):
    """'txn_id|lat|lon|event_time' -> dict."""
    txn_id, lat, lon, event_time = member.split("|")
    return {"txn_id": txn_id, "lat": float(lat), "lon": float(lon),
            "event_time": event_time, "ms": int(score)}


def too_fast(a, b):
    """True if going from swipe a to swipe b needs more than 900 km/h (or zero time but some distance)."""
    km = haversine_km(a["lat"], a["lon"], b["lat"], b["lon"])
    hours = abs(b["ms"] - a["ms"]) / 3_600_000
    if hours == 0:
        return km > 0
    return km / hours > MAX_SPEED_KMH


def first_other(items, txn_id):
    """First swipe in [(member, score), ...] that isn't the new swipe itself, or None."""
    for member, score in items:
        swipe = parse_travel(member, score)
        if swipe["txn_id"] != txn_id:
            return swipe
    return None


def detect_travel(r, swipe, round_id):
    """Pattern 1: consecutive in-person swipes on one card faster than 900 km/h."""
    if swipe["channel"] != "in_person":
        return  # online lat/lon is the merchant's address, not where the card was
    card = swipe["card_id"]
    t = to_ms(swipe["event_time"])
    key = f"travel:{card}"
    alerted_key = f"travel_alerted:{card}"
    new = {"txn_id": swipe["txn_id"], "lat": swipe["lat"], "lon": swipe["lon"],
           "event_time": swipe["event_time"], "ms": t}

    pipe = r.pipeline()
    pipe.zadd(key, {f"{new['txn_id']}|{new['lat']}|{new['lon']}|{new['event_time']}": t})
    pipe.zremrangebyscore(key, "-inf", f"({t - HISTORY_MS}")
    pipe.expire(key, KEY_TTL)
    # Neighbours in event time. num=3 so the new swipe itself (or a tie) can't hide the real neighbour.
    pipe.zrevrangebyscore(key, t, "-inf", start=0, num=3, withscores=True)
    pipe.zrangebyscore(key, t, "+inf", start=0, num=3, withscores=True)
    pipe.exists(alerted_key)
    _, _, _, before, after, already_alerted = pipe.execute()

    if already_alerted:
        return  # one impossible-travel alert per card per round

    prev_swipe = first_other(before, new["txn_id"])
    next_swipe = first_other(after, new["txn_id"])

    # Report the LATER swipe of the impossible pair.
    if prev_swipe and too_fast(prev_swipe, new):
        flagged = new
    elif next_swipe and too_fast(new, next_swipe):
        flagged = next_swipe  # the new swipe arrived late and sits before a swipe already seen
    else:
        return

    if not r.set(alerted_key, 1, nx=True, ex=KEY_TTL):
        return
    alerts.send_alert({
        "round_id": round_id,
        "pattern": "impossible_travel",
        "card_id": card,
        "txn_ids": [flagged["txn_id"]],
        "event_time": flagged["event_time"],
    })


# ---------- not used yet ----------

def handle_note(r, note, round_id):
    """Cardholder notes, only used by pattern 1 (optional LLM step). Ignored for now."""
    pass


def flush_at_eos(r, round_id):
    """At EOS, decide anything still pending (needed later for pattern 3). Nothing to do yet."""
    pass
