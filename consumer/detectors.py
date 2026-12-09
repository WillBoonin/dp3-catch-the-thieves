"""
Fraud detectors. Each function gets one (already de-duplicated) swipe and the Redis client,
and calls alerts.send_alert(...) when it finds fraud.

Empty for now: pattern 2 is filled in during Step 2, pattern 1 during Step 3.
"""


def detect_card_testing(r, swipe, round_id):
    """Pattern 2: 5+ swipes under $2.00 on one card within any 10 minutes of event time. (Step 2)"""
    pass


def detect_travel(r, swipe, round_id):
    """Pattern 1: consecutive in-person swipes on one card faster than 900 km/h. (Step 3)"""
    pass


def handle_note(r, note, round_id):
    """Cardholder notes, only used by pattern 1 (optional LLM step). Ignored for now."""
    pass


def flush_at_eos(r, round_id):
    """At EOS, decide anything still pending (needed later for pattern 3). Nothing to do yet."""
    pass
