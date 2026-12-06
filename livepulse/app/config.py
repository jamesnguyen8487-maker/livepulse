"""Settings, read from environment variables so the same code runs locally and in Docker."""
import os

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./livepulse.db")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "live-events")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "livepulse-workers")

# Rate limit: max events one user can send to one stream per window
RATE_LIMIT_MAX = int(os.getenv("RATE_LIMIT_MAX", "20"))
RATE_LIMIT_WINDOW_S = int(os.getenv("RATE_LIMIT_WINDOW_S", "10"))

# How long we remember an event id for de-duplication
DEDUP_TTL_S = int(os.getenv("DEDUP_TTL_S", "86400"))
