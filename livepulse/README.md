# LivePulse: real-time backend for live-stream shopping

LivePulse is a backend service for TikTok LIVE-style shopping streams. Merchants go live. Viewers join, comment, send gifts and buy products. The service keeps live stats, such as viewers now, peak viewers, revenue and a top-supporters leaderboard, up to date in real time, even when thousands of events arrive per second.

**Stack:** Python (FastAPI, asyncio) · Kafka · Redis · MySQL · Docker Compose · pytest

## Architecture

```
 viewers / merchants
         │  HTTP
         ▼
 ┌───────────────┐   publish (key = stream_id)   ┌──────────────┐
 │  API (FastAPI)│ ─────────────────────────────▶│    Kafka     │  topic: live-events
 │  validate,    │                               │  6 partitions│
 │  rate-limit   │◀── read live stats ──┐        └──────┬───────┘
 └───────────────┘                      │               │ consumer group
                                   ┌────┴────┐   ┌──────▼───────┐
                                   │  Redis  │◀──│  Worker(s)   │  apply event
                                   │ live    │   │  idempotent  │
                                   │ stats   │   └──────┬───────┘
                                   └─────────┘          │
                                                  ┌─────▼─────┐
                                                  │  MySQL    │  source of truth
                                                  └───────────┘
```

1. `POST /streams/{id}/events` checks the request, applies a per-user rate limit in Redis, publishes the event to Kafka and returns **202 Accepted** straight away.
2. Workers read from Kafka, write each event to MySQL, then update Redis counters, sorted sets and hashes.
3. Read endpoints (`/stats`, `/leaderboard`) are served entirely from Redis, so they stay fast.

## Design decisions

| Decision | Why |
|---|---|
| **Asynchronous writes via Kafka** | Traffic spikes when a big creator goes live. The API only validates and enqueues, so it never waits on the database. Kafka absorbs the burst and workers catch up. |
| **Partition key = stream_id** | All events for one stream go to the same partition, so they're processed in order. Different streams spread across partitions, so they're processed in parallel. |
| **At-least-once delivery + idempotent processing** | Workers commit the Kafka offset only *after* an event is applied. A crash means redelivery, never loss. Duplicates are caught in two layers: Redis `SET NX` on the event id (fast), then a `UNIQUE(event_id)` constraint in MySQL (guaranteed). Clients send their own `event_id`, so a retried HTTP request isn't double-counted either. |
| **MySQL = source of truth, Redis = rebuildable view** | If Redis loses data, `POST /streams/{id}/rebuild` recomputes the stats from MySQL with SQL aggregates. |
| **Atomic Redis operations** | Revenue, gift count and leaderboard are updated in one `MULTI/EXEC` transaction. Peak viewers uses `ZADD ... GT`, an atomic "max", so concurrent joins can't lose an update. |
| **Fixed-window rate limiting** | Stops one user flooding a stream (`429` + `Retry-After`). It's a Redis `INCR` + `EXPIRE` per user, per stream, per window. |
| **Kafka producer `acks=all` + idempotence** | An event is only acknowledged once it's safely stored, and producer retries can't create duplicates. |

## Run it

```bash
docker compose up --build              # MySQL, Redis, Kafka, API, worker
docker compose up --scale worker=3     # scale out: workers share partitions
```

The API runs on http://localhost:8000. Interactive docs are at http://localhost:8000/docs.

```bash
# create a stream
curl -X POST localhost:8000/streams -H 'content-type: application/json' \
     -d '{"merchant_id":"shop-1","title":"Sneaker drop"}'

# send events
curl -X POST localhost:8000/streams/1/events -H 'content-type: application/json' \
     -d '{"user_id":"alice","type":"join"}'
curl -X POST localhost:8000/streams/1/events -H 'content-type: application/json' \
     -d '{"user_id":"alice","type":"purchase","amount_cents":4999}'

# read live stats and leaderboard
curl localhost:8000/streams/1/stats
curl localhost:8000/streams/1/leaderboard
```

## Tests

The tests need no Docker. fakeredis, in-memory SQLite and an in-memory bus stand in for Redis, MySQL and Kafka.

```bash
pip install -r requirements-dev.txt
pytest -q
```

They cover live stats and the leaderboard, duplicate delivery counted exactly once, the database catching duplicates if Redis forgets, rebuilding stats after the cache is lost, validation and 404s, rate limiting, and peak tracking under 50 concurrent joins.

## Load test

```bash
python loadtest.py --events 20000 --concurrency 200
```

It reports API throughput (events/s), POST latency (p50/p95/p99) and end-to-end lag, meaning how long until the workers have applied every event.

| Setup | Throughput | p50 / p99 latency | Worker lag |
|---|---|---|---|
| 1 worker | _fill in_ | _fill in_ | _fill in_ |
| 3 workers | _fill in_ | _fill in_ | _fill in_ |

## What I'd do next

- **Batch MySQL writes** in the worker (insert many events per transaction) to raise throughput.
- **Sliding-window or token-bucket rate limiting**, to avoid bursts at window edges.
- **Dead-letter topic** for events that keep failing, instead of retrying forever.
- **Metrics** (Prometheus: consumer lag, events/s, error rate) and dashboards.
- **WebSocket push** of stats to viewers, instead of clients polling.
