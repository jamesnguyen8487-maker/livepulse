"""HTTP API (FastAPI).

Writes are asynchronous: POST /events validates the request, puts it on Kafka and
returns 202 straight away. Workers apply it in the background. This keeps the
API fast during traffic spikes (e.g. a popular creator going live) because the
API never waits on the database.
"""
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Response
from redis.asyncio import Redis
from sqlalchemy import select

from . import config
from .bus import Bus, KafkaBus
from .db import create_tables, make_engine, make_sessionmaker
from .models import EventIn, LeaderboardEntry, StatsOut, Stream, StreamIn, StreamOut
from .processing import k, read_leaderboard, read_stats, rebuild_stats, allow_request


def create_app(bus: Bus | None = None, redis: Redis | None = None, sessions=None) -> FastAPI:
    """Dependencies can be injected, so tests run without Kafka, Redis or MySQL."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        engine = None
        if sessions is None:
            engine = make_engine()
            await create_tables(engine)
            app.state.sessions = make_sessionmaker(engine)
        else:
            app.state.sessions = sessions
        app.state.redis = redis or Redis.from_url(config.REDIS_URL)
        app.state.bus = bus or KafkaBus()
        await app.state.bus.start()
        yield
        await app.state.bus.stop()
        if engine is not None:
            await engine.dispose()

    app = FastAPI(title="LivePulse", lifespan=lifespan)

    async def stream_exists(stream_id: int) -> bool:
        # Cache the "does this stream exist" check, so a busy stream doesn't hit
        # MySQL on every single event.
        r: Redis = app.state.redis
        if await r.exists(k(stream_id, "exists")):
            return True
        async with app.state.sessions() as s:
            found = await s.get(Stream, stream_id) is not None
        if found:
            await r.set(k(stream_id, "exists"), 1, ex=3600)
        return found

    @app.get("/health")
    async def health():
        await app.state.redis.ping()
        return {"status": "ok"}

    @app.post("/streams", response_model=StreamOut, status_code=201)
    async def create_stream(body: StreamIn):
        async with app.state.sessions() as s:
            stream = Stream(merchant_id=body.merchant_id, title=body.title)
            s.add(stream)
            await s.commit()
            await s.refresh(stream)
        return StreamOut(id=stream.id, merchant_id=stream.merchant_id, title=stream.title)

    @app.get("/streams/{stream_id}", response_model=StreamOut)
    async def get_stream(stream_id: int):
        async with app.state.sessions() as s:
            stream = await s.get(Stream, stream_id)
        if stream is None:
            raise HTTPException(404, "stream not found")
        return StreamOut(id=stream.id, merchant_id=stream.merchant_id, title=stream.title)

    @app.post("/streams/{stream_id}/events", status_code=202)
    async def post_event(stream_id: int, body: EventIn, response: Response):
        if not await stream_exists(stream_id):
            raise HTTPException(404, "stream not found")
        if not await allow_request(stream_id, body.user_id, app.state.redis, time.time()):
            response.headers["Retry-After"] = str(config.RATE_LIMIT_WINDOW_S)
            raise HTTPException(429, "rate limit exceeded")
        event = {**body.model_dump(mode="json"), "stream_id": stream_id, "ts": time.time()}
        await app.state.bus.publish(str(stream_id), event)
        return {"accepted": True, "event_id": body.event_id}

    @app.get("/streams/{stream_id}/stats", response_model=StatsOut)
    async def stats(stream_id: int):
        if not await stream_exists(stream_id):
            raise HTTPException(404, "stream not found")
        return await read_stats(stream_id, app.state.redis)

    @app.get("/streams/{stream_id}/leaderboard", response_model=list[LeaderboardEntry])
    async def leaderboard(stream_id: int, limit: int = Query(10, ge=1, le=100)):
        if not await stream_exists(stream_id):
            raise HTTPException(404, "stream not found")
        return await read_leaderboard(stream_id, app.state.redis, limit)

    @app.post("/streams/{stream_id}/rebuild", response_model=StatsOut)
    async def rebuild(stream_id: int):
        if not await stream_exists(stream_id):
            raise HTTPException(404, "stream not found")
        return await rebuild_stats(stream_id, app.state.redis, app.state.sessions)

    return app


app = create_app()
