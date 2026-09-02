"""Rate limiters for public and authentication endpoints.

``SlidingWindowRateLimiter`` is a single-process, in-memory limiter for
development: it keeps a bounded deque of accepted timestamps per caller key
and prunes expired hits on every check. Every replica of a horizontally
scaled deployment would keep its own independent budget, so the documented
limits (login, webhook) would be exceeded N-fold across N replicas.
``RedisRateLimiter`` fixes that by keeping the count in Redis, shared by
every replica that points at the same server.
"""

from __future__ import annotations

import logging
import math
import time
from collections import deque
from threading import Lock
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from redis.asyncio import Redis

logger = logging.getLogger(__name__)


class SlidingWindowRateLimiter:
    """A thread-safe, in-memory sliding-window rate limiter.

    ``allow`` records the hit when the caller is within budget and returns
    ``True``; once the caller has as many hits within ``window_seconds`` as the
    policy's ``limit``, further calls return ``False`` until the oldest hit
    ages out of the window.

    Per-process only: use ``RedisRateLimiter`` when the deployment runs more
    than one replica.
    """

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = {}
        self._lock = Lock()

    async def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
        """Return whether ``key`` may act now, consuming one hit when allowed."""
        now = monotonic()
        with self._lock:
            hits = self._hits.get(key)
            if hits is None:
                self._hits[key] = deque([now])
                return True
            while hits and now - hits[0] >= window_seconds:
                hits.popleft()
            if len(hits) >= limit:
                return False
            hits.append(now)
            return True


class RedisRateLimiter:
    """A fixed-window rate limiter shared across replicas via Redis.

    Algorithm: each call maps to the key
    ``flowos:ratelimit:{key}:{window_start}``, where ``window_start`` is the
    current window's start time (wall-clock seconds floored to
    ``window_seconds``). A single MULTI/EXEC pipeline issues ``INCR`` on that
    key followed by ``EXPIRE`` for ``ceil(window_seconds) + 1`` seconds (so the
    key outlives its window and is cleaned up rather than kept forever), and
    the request is allowed when the resulting count is ``<= limit``.

    Known property (fixed window vs. sliding window): requests can burst at
    the window boundary. A caller can use its full budget in the last instant
    of one window and its full budget again in the first instant of the next,
    admitting up to ``2 * limit`` requests within a short span even though
    each window individually stayed within budget.

    Failure semantics: if Redis is unreachable or the pipeline raises, this
    fails closed and returns ``False`` on every call, because it guards
    endpoints such as login and webhook ingestion, where the safe default
    under a broken dependency is loud rejection, not silently unlimited
    access. See docs/failure-semantics.md. A warning is logged at most once
    per ``_WARNING_INTERVAL_SECONDS`` of continued outage, not on every
    rejected call, so a sustained outage under load does not itself become a
    log-volume incident; one info line marks Redis answering again.
    """

    _WARNING_INTERVAL_SECONDS = 60.0

    def __init__(self, redis: Redis) -> None:
        self._redis = redis
        self._last_warned_at: float | None = None
        self._in_outage = False

    async def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
        """Return whether ``key`` may act now under the given policy."""
        window_start = int(time.time() // window_seconds) * window_seconds
        redis_key = f"flowos:ratelimit:{key}:{window_start}"
        expire_seconds = math.ceil(window_seconds) + 1
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.incr(redis_key)
                pipe.expire(redis_key, expire_seconds)
                count, _ = await pipe.execute()
        except Exception:
            self._log_failure()
            return False
        if self._in_outage:
            logger.info("Redis rate limiter reachable again")
            self._in_outage = False
        return int(count) <= limit

    def _log_failure(self) -> None:
        """Warn at most once per outage window; track that an outage is ongoing."""
        now = monotonic()
        if (
            self._last_warned_at is None
            or now - self._last_warned_at >= self._WARNING_INTERVAL_SECONDS
        ):
            logger.warning("Redis rate limiter unreachable; failing closed")
            self._last_warned_at = now
        self._in_outage = True
