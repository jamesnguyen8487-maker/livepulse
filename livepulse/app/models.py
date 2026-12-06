"""Database tables (SQLAlchemy) and API request/response schemas (Pydantic)."""
from datetime import datetime, timezone
from enum import Enum
from uuid import uuid4

from pydantic import BaseModel, Field, model_validator
from sqlalchemy import BigInteger, DateTime, Integer, String, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class Stream(Base):
    __tablename__ = "streams"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    merchant_id: Mapped[str] = mapped_column(String(64), index=True)
    title: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class EventRecord(Base):
    """Every processed event, kept as the durable source of truth.

    The unique constraint on event_id is a second line of defence against
    duplicates (Redis de-dup is the first).
    """
    __tablename__ = "events"
    __table_args__ = (UniqueConstraint("event_id", name="uq_event_id"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(64))
    stream_id: Mapped[int] = mapped_column(Integer, index=True)
    user_id: Mapped[str] = mapped_column(String(64))
    type: Mapped[str] = mapped_column(String(16))
    amount_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# ---------- API schemas ----------

class EventType(str, Enum):
    join = "join"          # viewer enters the stream
    leave = "leave"        # viewer leaves
    comment = "comment"
    gift = "gift"          # viewer sends a paid gift to the creator
    purchase = "purchase"  # viewer buys a product shown in the stream


class StreamIn(BaseModel):
    merchant_id: str = Field(min_length=1, max_length=64)
    title: str = Field(min_length=1, max_length=200)


class StreamOut(BaseModel):
    id: int
    merchant_id: str
    title: str


class EventIn(BaseModel):
    # Clients send their own id so a retried request is not counted twice.
    event_id: str = Field(default_factory=lambda: uuid4().hex, max_length=64)
    user_id: str = Field(min_length=1, max_length=64)
    type: EventType
    amount_cents: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def money_only_on_paid_events(self):
        paid = self.type in (EventType.gift, EventType.purchase)
        if paid and self.amount_cents <= 0:
            raise ValueError("gift and purchase events need amount_cents > 0")
        if not paid and self.amount_cents != 0:
            raise ValueError("only gift and purchase events can carry an amount")
        return self


class StatsOut(BaseModel):
    stream_id: int
    viewers_now: int
    peak_viewers: int
    comments: int
    gifts: int
    purchases: int
    revenue_cents: int


class LeaderboardEntry(BaseModel):
    user_id: str
    total_cents: int
