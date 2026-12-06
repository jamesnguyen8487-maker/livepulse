"""Core logic: apply one event to Redis (live stats) and MySQL (durable record).

Kafka delivers at-least-once, so the same event can arrive twice. Processing is
made idempotent in two layers:
  1. Redis SET NX on the event id (fast path, catches almost every duplicate)
  2. A unique constraint on events.event_id in MySQL (catches the rest)
"""
from redis.asyncio import Redis
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import config
from .models import EventRecord


def k(stream_id: int, name: str) -> str:
    return f"stream:{stream_id}:{name}"


PEAKS_KEY = "streams:peak_viewers"  # sorted set: member = stream id, score = peak


async def apply_event(event: dict, r: Redis, sessions: async_sessionmaker[AsyncSession]) -> bool:
    """Returns True if the event was applied, False if it was a duplicate."""
    seen_key = f"seen:{event['event_id']}"
    if not await r.set(seen_key, 1, nx=True, ex=config.DEDUP_TTL_S):
        return False

    try:
        async with sessions() as s:
            s.add(EventRecord(
                event_id=event["event_id"], stream_id=event["stream_id"],
                user_id=event["user_id"], type=event["type"],
                amount_cents=event.get("amount_cents", 0),
            ))
            await s.commit()
    except IntegrityError:
        return False  # already stored by an earlier delivery
    except Exception:
        # Transient failure (e.g. DB down): forget the de-dup marker so the
        # redelivered event is processed instead of being dropped as a duplicate.
        await r.delete(seen_key)
        raise

    await _update_live_stats(event, r)
    return True


async def _update_live_stats(event: dict, r: Redis) -> None:
    sid, etype = event["stream_id"], event["type"]
    amount = event.get("amount_cents", 0)

    if etype == "join":
        viewers = await r.incr(k(sid, "viewers"))
        # ZADD ... GT only raises the score, giving an atomic "peak = max(peak, viewers)"
        await r.zadd(PEAKS_KEY, {str(sid): viewers}, gt=True)
    elif etype == "leave":
        viewers = await r.decr(k(sid, "viewers"))
        if viewers < 0:  # a leave arrived for someone we never saw join
            await r.set(k(sid, "viewers"), 0)
    elif etype == "comment":
        await r.hincrby(k(sid, "counts"), "comments", 1)
    elif etype in ("gift", "purchase"):
        pipe = r.pipeline(transaction=True)  # MULTI/EXEC: all three updates or none
        pipe.hincrby(k(sid, "counts"), "gifts" if etype == "gift" else "purchases", 1)
        pipe.hincrby(k(sid, "counts"), "revenue_cents", amount)
        pipe.zincrby(k(sid, "leaderboard"), amount, event["user_id"])
        await pipe.execute()


async def read_stats(stream_id: int, r: Redis) -> dict:
    pipe = r.pipeline(transaction=False)
    pipe.get(k(stream_id, "viewers"))
    pipe.zscore(PEAKS_KEY, str(stream_id))
    pipe.hgetall(k(stream_id, "counts"))
    viewers, peak, counts = await pipe.execute()
    counts = {key.decode() if isinstance(key, bytes) else key: int(v) for key, v in counts.items()}
    return {
        "stream_id": stream_id,
        "viewers_now": int(viewers or 0),
        "peak_viewers": int(peak or 0),
        "comments": counts.get("comments", 0),
        "gifts": counts.get("gifts", 0),
        "purchases": counts.get("purchases", 0),
        "revenue_cents": counts.get("revenue_cents", 0),
    }


async def read_leaderboard(stream_id: int, r: Redis, limit: int = 10) -> list[dict]:
    rows = await r.zrevrange(k(stream_id, "leaderboard"), 0, limit - 1, withscores=True)
    return [{"user_id": u.decode() if isinstance(u, bytes) else u, "total_cents": int(score)}
            for u, score in rows]


async def rebuild_stats(stream_id: int, r: Redis, sessions: async_sessionmaker[AsyncSession]) -> dict:
    """Recompute a stream's live stats from MySQL, e.g. after Redis loses its data.

    MySQL is the source of truth; Redis is a fast, rebuildable view of it.
    Peak viewers cannot be recovered exactly from totals, so it is reset to the
    current viewer count.
    """
    from sqlalchemy import case, func, select

    amt = EventRecord.amount_cents
    t = EventRecord.type
    async with sessions() as s:
        row = (await s.execute(
            select(
                func.sum(case((t == "join", 1), else_=0)),
                func.sum(case((t == "leave", 1), else_=0)),
                func.sum(case((t == "comment", 1), else_=0)),
                func.sum(case((t == "gift", 1), else_=0)),
                func.sum(case((t == "purchase", 1), else_=0)),
                func.coalesce(func.sum(amt), 0),
            ).where(EventRecord.stream_id == stream_id)
        )).one()
        joins, leaves, comments, gifts, purchases, revenue = (int(x or 0) for x in row)
        board = (await s.execute(
            select(EventRecord.user_id, func.sum(amt))
            .where(EventRecord.stream_id == stream_id, t.in_(["gift", "purchase"]))
            .group_by(EventRecord.user_id)
        )).all()

    viewers = max(joins - leaves, 0)
    pipe = r.pipeline(transaction=True)
    pipe.delete(k(stream_id, "counts"), k(stream_id, "leaderboard"))
    pipe.set(k(stream_id, "viewers"), viewers)
    pipe.zadd(PEAKS_KEY, {str(stream_id): viewers})
    pipe.hset(k(stream_id, "counts"), mapping={
        "comments": comments, "gifts": gifts, "purchases": purchases, "revenue_cents": revenue})
    if board:
        pipe.zadd(k(stream_id, "leaderboard"), {u: int(total) for u, total in board})
    await pipe.execute()
    return await read_stats(stream_id, r)


async def allow_request(stream_id: int, user_id: str, r: Redis, now: float) -> bool:
    """Fixed-window rate limit per user per stream, stops one user flooding a stream."""
    window = int(now // config.RATE_LIMIT_WINDOW_S)
    key = f"rl:{stream_id}:{user_id}:{window}"
    pipe = r.pipeline(transaction=True)
    pipe.incr(key)
    pipe.expire(key, config.RATE_LIMIT_WINDOW_S * 2)
    count, _ = await pipe.execute()
    return count <= config.RATE_LIMIT_MAX
