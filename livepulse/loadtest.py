"""Load test: fire events at the API and measure throughput, latency and end-to-end lag.

Usage (with `docker compose up` running):
    python loadtest.py --events 20000 --concurrency 200

Reports:
  * API throughput (events/s) and p50/p95/p99 latency of POST /events
  * End-to-end lag: time until the worker has applied every event (stats are complete)
"""
import argparse
import asyncio
import random
import statistics
import time

import httpx


def pct(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * p))]


async def main(base: str, n: int, concurrency: int):
    async with httpx.AsyncClient(base_url=base, timeout=30,
                                 limits=httpx.Limits(max_connections=concurrency)) as client:
        sid = (await client.post("/streams", json={"merchant_id": "load", "title": "Load test"})).json()["id"]
        sem = asyncio.Semaphore(concurrency)
        latencies, errors = [], 0
        expected_revenue = 0

        async def send(i):
            nonlocal errors, expected_revenue
            kind = random.choices(["join", "comment", "gift", "purchase"], [3, 5, 1, 1])[0]
            amount = random.randint(100, 5000) if kind in ("gift", "purchase") else 0
            body = {"user_id": f"user{i % 5000}", "type": kind, "amount_cents": amount}
            async with sem:
                t0 = time.perf_counter()
                res = await client.post(f"/streams/{sid}/events", json=body)
                latencies.append((time.perf_counter() - t0) * 1000)
            if res.status_code == 202:
                expected_revenue += amount
            else:
                errors += 1

        start = time.perf_counter()
        await asyncio.gather(*(send(i) for i in range(n)))
        api_time = time.perf_counter() - start

        # wait for the workers to catch up
        deadline = time.perf_counter() + 120
        while True:
            stats = (await client.get(f"/streams/{sid}/stats")).json()
            if stats["revenue_cents"] >= expected_revenue:
                break
            if time.perf_counter() > deadline:
                raise SystemExit(f"workers did not catch up within 120s: {stats}")
            await asyncio.sleep(0.05)
        e2e_time = time.perf_counter() - start

    print(f"events sent:        {n} ({errors} rejected)")
    print(f"API throughput:     {n / api_time:,.0f} events/s")
    print(f"POST latency (ms):  p50 {pct(latencies, .50):.1f} | p95 {pct(latencies, .95):.1f} "
          f"| p99 {pct(latencies, .99):.1f} | mean {statistics.mean(latencies):.1f}")
    print(f"all events applied: {e2e_time:.2f}s after start "
          f"(worker lag after last request: {e2e_time - api_time:.2f}s)")
    print(f"final stats:        {stats}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--events", type=int, default=20000)
    ap.add_argument("--concurrency", type=int, default=200)
    a = ap.parse_args()
    asyncio.run(main(a.base, a.events, a.concurrency))
