"""Sliding-window rate limiter for public and authentication endpoints.

The limiter keeps a bounded deque of accepted timestamps per caller key and
prunes expired hits on every check, so memory stays proportional to the number
of active callers. All access is serialized through a single lock, making one
shared instance safe to use from the sync dependency threadpool.
"""

from __future__ import annotations

from collections import deque
from threading import Lock
from time import monotonic


class SlidingWindowRateLimiter:
    """A thread-safe, in-memory sliding-window rate limiter.

    ``allow`` records the hit when the caller is within budget and returns
    ``True``; once the caller has as many hits within ``window_seconds`` as the
    policy's ``limit``, further calls return ``False`` until the oldest hit
    ages out of the window.
    """

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = {}
        self._lock = Lock()

    def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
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
