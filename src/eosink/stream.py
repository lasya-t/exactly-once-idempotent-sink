"""Usage events on a Redis Stream, read by a consumer group, written to Postgres.

The consumer can be made to crash at the worst moments: after writing to Postgres but before acknowledging the
messages, or halfway through a batch. A crashed consumer's unacknowledged messages are claimed by the next one.
"""
from __future__ import annotations

import os
import random

import redis

STREAM, GROUP = "usage", "billing"


def client() -> redis.Redis:
    return redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6390/0"), decode_responses=True)


def reset(r: redis.Redis) -> None:
    r.delete(STREAM)
    r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)


def produce(r: redis.Redis, n: int, seed: int = 0, duplicate_share: float = 0.0) -> int:
    """n usage events. With duplicate_share, the producer also resends some events (a retry after a
    timeout), with the same event_id: duplicates that exist before the consumer even starts."""
    rng = random.Random(seed)
    sent = 0
    for i in range(n):
        ev = {"event_id": f"ev-{i:07d}", "subscriber": str(rng.randint(1, 500)), "mb": str(rng.randint(1, 900))}
        r.xadd(STREAM, ev)
        sent += 1
        if rng.random() < duplicate_share:
            r.xadd(STREAM, ev)
            sent += 1
    return sent
