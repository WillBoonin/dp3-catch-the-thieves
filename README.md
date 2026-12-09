# DP3: Catch the Thieves

A streaming fraud-detection pipeline for DS 3022. It reads a live WebSocket stream of credit card swipes, detects four fraud patterns while the stream is running, and reports each alert to the course grader. The full assignment spec is in [ASSIGNMENT.md](ASSIGNMENT.md).

## Architecture

```mermaid
flowchart LR
    A[WebSocket stream] --> B[producer]
    B --> C[(Kafka: swipes)]
    C --> D[consumer: detectors]
    D <--> R[(Redis)]
    D --> E[(Kafka: fraud-alerts)]
    E --> F[sender]
    F --> G[Grader]
```

| Service | Folder | What it does |
|---|---|---|
| `redpanda` | (image) | Single Kafka broker. Topics: `swipes` and `fraud-alerts`, 1 partition each, 1-hour retention |
| `redis` | (image) | Detector state, all keys with TTLs (`maxmemory 512mb`) |
| `producer` | `producer/` | Reads the WebSocket from `BOS` to `EOS` and writes every message to `swipes` (keyed by `card_id`). Adds `events_received` to `EOS` |
| `consumer` | `consumer/` | Drops duplicate `txn_id`s, runs the four detectors, writes alerts to `fraud-alerts`. At `EOS` it decides anything still pending, then writes a `DETECTOR_DONE` marker |
| `sender` | `sender/` | POSTs each alert to the grader's `/alert` as soon as it is read. On `DETECTOR_DONE` it POSTs `/submit` |

### Fraud patterns

| # | Pattern | Rule used | Code |
|---|---|---|---|
| 1 | Impossible travel | Consecutive in-person swipes on a card (by `event_time`) faster than 900 km/h. One alert per card per round | `detect_travel` |
| 2 | Card testing | 5+ swipes under $2.00 on a card within any 10 minutes. One alert per incident | `detect_card_testing` |
| 3 | Test then cash-out | A $500+ electronics/gift-card purchase with 1–2 swipes under $2.00 in the 15 minutes before it. Decided 20 simulated minutes later, or at `EOS` | `detect_cashout`, `release_cashouts` |
| 4 | Merchant burst | 20+ distinct cards at a merchant in 5 minutes and at least 5× its average over the previous 3 hours. Venues are skipped around their scheduled events | `detect_merchant_burst` |

All detectors are in [`consumer/detectors.py`](consumer/detectors.py). They work in simulated time (`event_time`), not the computer's clock. Late swipes are inserted into per-card or per-merchant Redis sorted sets at their correct time, so they are compared with their real neighbours.

## Setup

1. Install Docker Desktop and limit it to **2 CPUs and 4 GB of memory** (Settings → Resources). The stack's own limits in `docker-compose.yml` add up to 2.0 CPUs and about 3.25 GiB.
2. Get your token from `http://8zbjmo41-data.pods.uvarc.io/token/<your-computing-id>`.
3. Add these lines to your shell profile (`~/.zshrc` on a Mac, `~/.bashrc` on Linux), then open a new terminal:

   ```
   export WS_TOKEN=<your-token>
   export STUDENT_ID=<your-computing-id>
   ```

   Secrets are only read from the shell. They are never written in the code or committed.

## Running

From the repo folder, start each round with a clean stack:

```
docker compose down -v
docker compose up
```

`down -v` deletes the previous round's Kafka and Redis data. `up` rebuilds the images, so code changes are picked up. The producer connects, waits for the next round (rounds start at :00, :20 and :40), and the whole pipeline runs with no manual steps. About 19 minutes later the sender log shows the grader's `/submit` reply.

### Practice vs. production

The endpoint is set in **one line** at the top of `docker-compose.yml`:

```yaml
x-ws-endpoint: &ws_endpoint practice   # change to production for the one graded run
```

The producer, consumer and sender all read it.

### Pointing at a different stream or grader

The URLs come from environment variables with the course servers as defaults. Override them from your shell:

| Variable | Default | Used by |
|---|---|---|
| `WS_HOST` | `ws://8zbjmo41-data.pods.uvarc.io` | producer (WebSocket URL is `$WS_HOST/<endpoint>?token=$WS_TOKEN`) |
| `GRADER_URL` | `http://8zbjmo41-data.pods.uvarc.io` | sender (`/alert`, `/submit`) |
| `WS_TOKEN` | required | producer, sender |
| `STUDENT_ID` | required | sender (`/submit`) |

For example:

```
WS_HOST=ws://localhost:8000 GRADER_URL=http://localhost:9000 docker compose up
```

## Logs

Each service writes a log to `logs/` (mounted from your laptop, so it survives `docker compose down`). Each log adds a line of running totals every 10 seconds:

| File | Running totals |
|---|---|
| `logs/producer-<endpoint>-<time>.log` | messages received from the WebSocket, produced to Kafka, delivered, failed |
| `logs/consumer-<endpoint>-<time>.log` | messages processed, swipes, notes, duplicates skipped, alerts written to `fraud-alerts` (total and per pattern) |
| `logs/sender-<endpoint>-<time>.log` | alerts read, posted to the grader, failed, plus the `/submit` reply |

To keep the container output too, run this before `docker compose down`:

```
docker compose logs > logs/production-run.log
```

## Files

```
docker-compose.yml      the whole stack, with per-service CPU/memory limits
producer/main.py        WebSocket -> Kafka (swipes)
consumer/main.py        detector service: poll loop, duplicates, BOS/EOS handling, metrics log
consumer/detectors.py   the four fraud detectors (Redis sorted sets keyed by card or merchant)
consumer/alerts.py      writes alerts and the DETECTOR_DONE marker to fraud-alerts
sender/main.py          fraud-alerts -> grader (/alert, /submit)
ASSIGNMENT.md           the original assignment spec
```
