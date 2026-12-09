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
  cashout:pending            sorted set of big purchases waiting for a decision (pattern 3)
  mcards:<merchant_id>       sorted set, member card_id, score = latest event_time of that card (pattern 4)
  mburst_alerted:<merchant>  exists once this merchant has had a burst alert this round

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

# Pattern 3: test then cash-out
CASHOUT_AMOUNT = 500.00
CASHOUT_CATEGORIES = ("electronics", "gift_card")
PROBE_WINDOW_MS = 15 * 60 * 1000   # probes must be within ~15 min before the big purchase
MIN_PROBES, MAX_PROBES = 1, 2      # 1-2 probes; 5+ is card testing (pattern 2), not this
CASHOUT_HOLD_MS = 20 * 60 * 1000   # wait until the stream is 20 sim min past a big purchase before deciding
CHECK_PENDING_EVERY = 100          # look at pending big purchases every N swipes

# Pattern 4: merchant burst
BURST_WINDOW_MS = 5 * 60 * 1000          # short window: distinct cards in the last 5 sim minutes
BASELINE_MS = 3 * 60 * 60 * 1000         # baseline: the merchant's previous 3 sim hours
BURST_MIN_CARDS = 20                     # "dozens of cards"
BURST_MIN_RATIO = 5                      # "many times" the merchant's normal rate
VENUE_BEFORE_MS = 60 * 60 * 1000         # venue crowds: from 60 min before event_start...
VENUE_AFTER_MS = 30 * 60 * 1000          # ...to 30 min after

# Round state kept in memory (reset at BOS)
stream_clock_ms = 0      # newest event_time seen so far: the "watermark" used to decide held purchases
day_start_ms = 0         # midnight of the simulated day, so early-day baselines aren't under-counted
venue_events = {}        # merchant_id -> [event_start_ms, ...]
swipes_since_check = 0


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


# ---------- Pattern 3: test then cash-out ----------

def detect_cashout(r, swipe, round_id):
    """
    Pattern 3: a $500+ electronics/gift-card purchase with 1-2 tiny swipes in the 15 min before it.
    The big purchase can arrive before its probes, so it is only PARKED here; release_cashouts()
    decides it once the stream is CASHOUT_HOLD_MS past it (or at EOS).
    Tiny swipes themselves are already stored by detect_card_testing() (shared history).
    """
    if swipe["amount"] < CASHOUT_AMOUNT or swipe["category"] not in CASHOUT_CATEGORIES:
        return
    t = to_ms(swipe["event_time"])
    member = f"{swipe['card_id']}|{swipe['txn_id']}|{swipe['event_time']}"
    pipe = r.pipeline()
    pipe.zadd("cashout:pending", {member: t})
    pipe.expire("cashout:pending", KEY_TTL)
    pipe.execute()


def release_cashouts(r, round_id, everything=False):
    """Decide every parked big purchase the stream has moved CASHOUT_HOLD_MS past (or all of them at EOS)."""
    upper = "+inf" if everything else stream_clock_ms - CASHOUT_HOLD_MS
    ready = r.zrangebyscore("cashout:pending", "-inf", upper, withscores=True)
    if not ready:
        return

    # Count each purchase's probes: tiny swipes in [t - 15 min, t) on the same card, in one round trip
    pipe = r.pipeline()
    for member, t in ready:
        card = member.split("|")[0]
        pipe.zcount(f"tiny:{card}", int(t) - PROBE_WINDOW_MS, f"({int(t)}")
    probe_counts = pipe.execute()

    for (member, _), probes in zip(ready, probe_counts):
        if MIN_PROBES <= probes <= MAX_PROBES:
            card, txn_id, event_time = member.split("|")
            alerts.send_alert({
                "round_id": round_id,
                "pattern": "test_then_cashout",
                "card_id": card,
                "txn_ids": [txn_id],
                "event_time": event_time,
            })
    r.zrem("cashout:pending", *[member for member, _ in ready])


# ---------- Pattern 4: merchant burst ----------

def at_venue_event(merchant_id, t):
    """True if t falls in the crowd window (60 min before to 30 min after) of one of this venue's events."""
    for start in venue_events.get(merchant_id, []):
        if start - VENUE_BEFORE_MS <= t <= start + VENUE_AFTER_MS:
            return True
    return False


def detect_merchant_burst(r, swipe, round_id):
    """Pattern 4: dozens of distinct cards at one merchant in 5 min, many times its own normal rate."""
    merchant = swipe["merchant_id"]
    t = to_ms(swipe["event_time"])
    key = f"mcards:{merchant}"
    alerted_key = f"mburst_alerted:{merchant}"

    pipe = r.pipeline()
    pipe.zadd(key, {swipe["card_id"]: t}, gt=True)  # keep each card's LATEST time (a late swipe can't move it back)
    pipe.zremrangebyscore(key, "-inf", f"({t - BASELINE_MS - BURST_WINDOW_MS}")
    pipe.expire(key, KEY_TTL)
    pipe.zcount(key, t - BURST_WINDOW_MS, t)                                   # distinct cards now
    pipe.zcount(key, t - BURST_WINDOW_MS - BASELINE_MS, f"({t - BURST_WINDOW_MS}")  # distinct cards before
    pipe.exists(alerted_key)
    _, _, _, cards_now, cards_before, already_alerted = pipe.execute()

    if already_alerted or cards_now < BURST_MIN_CARDS:
        return
    if swipe["category"] == "venue" and at_venue_event(merchant, t):
        return  # crowd before a scheduled event, not fraud

    # Baseline = average distinct cards per 5-min window over the time we actually have (up to 3 hours).
    # Early in the day there is less than 3 hours of history, so divide by what exists.
    baseline_span = max(min(BASELINE_MS, t - BURST_WINDOW_MS - day_start_ms), BURST_WINDOW_MS)
    baseline_per_window = max(cards_before * BURST_WINDOW_MS / baseline_span, 1.0)
    if cards_now < BURST_MIN_RATIO * baseline_per_window:
        return

    if not r.set(alerted_key, 1, nx=True, ex=KEY_TTL):
        return
    alerts.send_alert({
        "round_id": round_id,
        "pattern": "merchant_burst",
        "merchant_id": merchant,
        "event_time": swipe["event_time"],  # the swipe that pushed the count over the threshold
    })


# ---------- round bookkeeping ----------

def start_round(bos):
    """At BOS: reset the in-memory clock and load the day's venue events."""
    global stream_clock_ms, day_start_ms, venue_events, swipes_since_check
    stream_clock_ms = 0
    swipes_since_check = 0
    day_start_ms = to_ms(f"{bos['sim_date']}T00:00:00.000Z") if bos.get("sim_date") else 0
    venue_events = {}
    for event in bos.get("venue_events", []):
        venue_events.setdefault(event["merchant_id"], []).append(to_ms(event["event_start"]))


def advance_clock(r, swipe, round_id):
    """Move the watermark forward and, every CHECK_PENDING_EVERY swipes, decide held big purchases."""
    global stream_clock_ms, swipes_since_check
    stream_clock_ms = max(stream_clock_ms, to_ms(swipe["event_time"]))
    swipes_since_check += 1
    if swipes_since_check >= CHECK_PENDING_EVERY:
        swipes_since_check = 0
        release_cashouts(r, round_id)


def handle_note(r, note, round_id):
    """Cardholder notes, only used by pattern 1 (optional LLM step). Ignored for now."""
    pass


def flush_at_eos(r, round_id):
    """At EOS every event has arrived: decide every big purchase still being held."""
    release_cashouts(r, round_id, everything=True)
