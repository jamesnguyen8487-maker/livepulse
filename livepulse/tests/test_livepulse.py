"""End-to-end tests with no external services: fakeredis, in-memory SQLite and an
in-memory bus stand in for Redis, MySQL and Kafka."""
import asyncio

import fakeredis.aioredis
import httpx
import pytest
import pytest_asyncio
from sqlalchemy.pool import StaticPool
from sqlalchemy.ext.asyncio import create_async_engine

from app import config
from app.api import create_app
from app.bus import InMemoryBus
from app.db import create_tables, make_sessionmaker
from app.processing import apply_event


@pytest_asyncio.fixture
async def env():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool,
                                 connect_args={"check_same_thread": False})
    await create_tables(engine)
    sessions = make_sessionmaker(engine)
    r = fakeredis.aioredis.FakeRedis()
    bus = InMemoryBus()
    app = create_app(bus=bus, redis=r, sessions=sessions)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, bus, r, sessions
    await engine.dispose()


async def drain(bus, r, sessions, redeliver=False):
    """Act as the worker. With redeliver=True every event is applied twice,
    simulating Kafka's at-least-once delivery."""
    applied = 0
    while not bus.queue.empty():
        ev = bus.queue.get_nowait()
        applied += await apply_event(ev, r, sessions)
        if redeliver:
            applied += await apply_event(ev, r, sessions)
    return applied


async def make_stream(client):
    res = await client.post("/streams", json={"merchant_id": "shop-1", "title": "Sneaker drop"})
    assert res.status_code == 201
    return res.json()["id"]


@pytest.mark.asyncio
async def test_stats_and_leaderboard(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    events = [
        {"user_id": "a", "type": "join"},
        {"user_id": "b", "type": "join"},
        {"user_id": "c", "type": "join"},
        {"user_id": "c", "type": "leave"},
        {"user_id": "a", "type": "comment"},
        {"user_id": "a", "type": "gift", "amount_cents": 500},
        {"user_id": "b", "type": "purchase", "amount_cents": 4999},
        {"user_id": "a", "type": "gift", "amount_cents": 200},
    ]
    for e in events:
        assert (await client.post(f"/streams/{sid}/events", json=e)).status_code == 202
    await drain(bus, r, sessions)

    stats = (await client.get(f"/streams/{sid}/stats")).json()
    assert stats == {"stream_id": sid, "viewers_now": 2, "peak_viewers": 3, "comments": 1,
                     "gifts": 2, "purchases": 1, "revenue_cents": 5699}
    board = (await client.get(f"/streams/{sid}/leaderboard")).json()
    assert board == [{"user_id": "b", "total_cents": 4999}, {"user_id": "a", "total_cents": 700}]


@pytest.mark.asyncio
async def test_duplicate_delivery_is_counted_once(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    await client.post(f"/streams/{sid}/events",
                      json={"event_id": "e1", "user_id": "a", "type": "gift", "amount_cents": 300})
    # client retries the same request (same event_id), and Kafka redelivers too
    await client.post(f"/streams/{sid}/events",
                      json={"event_id": "e1", "user_id": "a", "type": "gift", "amount_cents": 300})
    applied = await drain(bus, r, sessions, redeliver=True)
    assert applied == 1
    stats = (await client.get(f"/streams/{sid}/stats")).json()
    assert stats["revenue_cents"] == 300 and stats["gifts"] == 1


@pytest.mark.asyncio
async def test_db_unique_constraint_catches_duplicate_if_redis_forgets(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    ev = {"event_id": "e2", "stream_id": sid, "user_id": "a", "type": "gift", "amount_cents": 100}
    assert await apply_event(ev, r, sessions) is True
    await r.delete("seen:e2")  # e.g. de-dup key expired or Redis restarted
    assert await apply_event(ev, r, sessions) is False


@pytest.mark.asyncio
async def test_rebuild_from_mysql_after_redis_loss(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    for e in [{"user_id": "a", "type": "join"}, {"user_id": "a", "type": "comment"},
              {"user_id": "a", "type": "purchase", "amount_cents": 1500}]:
        await client.post(f"/streams/{sid}/events", json=e)
    await drain(bus, r, sessions)
    before = (await client.get(f"/streams/{sid}/stats")).json()

    await r.flushall()  # simulate losing the cache
    after = (await client.post(f"/streams/{sid}/rebuild")).json()
    assert after == before
    board = (await client.get(f"/streams/{sid}/leaderboard")).json()
    assert board == [{"user_id": "a", "total_cents": 1500}]


@pytest.mark.asyncio
async def test_validation_and_errors(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    # gifts must carry money, comments must not
    assert (await client.post(f"/streams/{sid}/events",
                              json={"user_id": "a", "type": "gift"})).status_code == 422
    assert (await client.post(f"/streams/{sid}/events",
                              json={"user_id": "a", "type": "comment", "amount_cents": 5})).status_code == 422
    assert (await client.post("/streams/999/events",
                              json={"user_id": "a", "type": "join"})).status_code == 404
    assert (await client.get("/streams/999/stats")).status_code == 404


@pytest.mark.asyncio
async def test_rate_limit(env, monkeypatch):
    client, bus, r, sessions = env
    monkeypatch.setattr(config, "RATE_LIMIT_MAX", 3)
    sid = await make_stream(client)
    codes = [(await client.post(f"/streams/{sid}/events",
                                json={"user_id": "spammer", "type": "comment"})).status_code
             for _ in range(5)]
    assert codes == [202, 202, 202, 429, 429]
    # a different user is unaffected
    assert (await client.post(f"/streams/{sid}/events",
                              json={"user_id": "normal", "type": "comment"})).status_code == 202


@pytest.mark.asyncio
async def test_concurrent_joins_track_peak(env):
    client, bus, r, sessions = env
    sid = await make_stream(client)
    await asyncio.gather(*[client.post(f"/streams/{sid}/events",
                                       json={"user_id": f"u{i}", "type": "join"}) for i in range(50)])
    await drain(bus, r, sessions)
    for i in range(20):
        await client.post(f"/streams/{sid}/events", json={"user_id": f"u{i}", "type": "leave"})
    await drain(bus, r, sessions)
    stats = (await client.get(f"/streams/{sid}/stats")).json()
    assert stats["viewers_now"] == 30 and stats["peak_viewers"] == 50
