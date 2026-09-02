"""Tests for the sliding-window and Redis-backed rate limiters."""

from __future__ import annotations

from typing import TYPE_CHECKING

import fakeredis.aioredis

from flowforge.infrastructure import rate_limit as rate_limit_module
from flowforge.infrastructure.rate_limit import RedisRateLimiter, SlidingWindowRateLimiter

if TYPE_CHECKING:
    import pytest


async def test_allows_requests_up_to_limit() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        assert await limiter.allow("caller", limit=3, window_seconds=60)


async def test_denies_request_past_limit() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        assert await limiter.allow("caller", limit=3, window_seconds=60)
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False


async def test_keys_have_independent_budgets() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        await limiter.allow("first", limit=3, window_seconds=60)
    assert await limiter.allow("second", limit=3, window_seconds=60) is True


async def test_denial_does_not_consume_budget() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        await limiter.allow("caller", limit=3, window_seconds=60)
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False


async def test_window_refills_after_elapsed_time(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module, "monotonic", lambda: now["value"])
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        assert await limiter.allow("caller", limit=3, window_seconds=60)

    now["value"] = 1_060.0
    assert await limiter.allow("caller", limit=3, window_seconds=60) is True


async def test_expired_hits_are_pruned_within_window(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module, "monotonic", lambda: now["value"])
    limiter = SlidingWindowRateLimiter()
    assert await limiter.allow("caller", limit=3, window_seconds=60)  # t=1000

    now["value"] = 1_059.0
    assert await limiter.allow("caller", limit=3, window_seconds=60)  # t=1059
    assert await limiter.allow("caller", limit=3, window_seconds=60)  # t=1059
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False

    now["value"] = 1_060.0
    assert await limiter.allow("caller", limit=3, window_seconds=60) is True


class _RaisingPipeline:
    async def __aenter__(self) -> _RaisingPipeline:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None

    def incr(self, key: str) -> _RaisingPipeline:
        raise ConnectionError("redis unreachable")


class _RaisingRedis:
    def pipeline(self, *, transaction: bool = True) -> _RaisingPipeline:
        return _RaisingPipeline()


async def test_redis_limiter_allows_up_to_limit_then_refuses() -> None:
    server = fakeredis.aioredis.FakeRedis()
    limiter = RedisRateLimiter(server)
    for _ in range(3):
        assert await limiter.allow("caller", limit=3, window_seconds=60)
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False


async def test_redis_limiter_window_rollover_refills_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = fakeredis.aioredis.FakeRedis()
    limiter = RedisRateLimiter(server)
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module.time, "time", lambda: now["value"])

    for _ in range(3):
        assert await limiter.allow("caller", limit=3, window_seconds=60)
    assert await limiter.allow("caller", limit=3, window_seconds=60) is False

    now["value"] = 1_060.0
    assert await limiter.allow("caller", limit=3, window_seconds=60) is True


async def test_redis_limiter_shares_count_across_instances_on_same_server() -> None:
    server = fakeredis.aioredis.FakeRedis()
    first = RedisRateLimiter(server)
    second = RedisRateLimiter(server)

    for _ in range(3):
        assert await first.allow("caller", limit=3, window_seconds=60)
    # The budget is exhausted from the second instance's point of view too,
    # because both share the same underlying Redis server.
    assert await second.allow("caller", limit=3, window_seconds=60) is False


async def test_redis_limiter_fails_closed_when_redis_is_unreachable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    limiter = RedisRateLimiter(_RaisingRedis())  # type: ignore[arg-type]
    with caplog.at_level("WARNING"):
        assert await limiter.allow("caller", limit=3, window_seconds=60) is False
    assert any("failing closed" in record.message for record in caplog.records)


async def test_redis_limiter_warns_once_per_outage_window(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module, "monotonic", lambda: now["value"])
    limiter = RedisRateLimiter(_RaisingRedis())  # type: ignore[arg-type]

    with caplog.at_level("WARNING"):
        assert await limiter.allow("caller", limit=3, window_seconds=60) is False
        now["value"] = 1_010.0  # still within the 60s outage warning window
        assert await limiter.allow("caller", limit=3, window_seconds=60) is False

    warnings = [record for record in caplog.records if "failing closed" in record.message]
    assert len(warnings) == 1
