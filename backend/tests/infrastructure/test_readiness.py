"""Tests for the readiness probe factories."""

from __future__ import annotations

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from flowforge.infrastructure.readiness import database_probe, redis_probe


async def test_database_probe_succeeds_against_a_reachable_database() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        probe = database_probe(engine)
        await probe()  # must not raise
    finally:
        await engine.dispose()


async def test_database_probe_raises_when_the_database_is_unreachable() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    await engine.dispose()  # a disposed engine still errors on connect attempts

    class _BrokenEngine:
        def connect(self) -> None:
            raise ConnectionRefusedError("no database here")

    probe = database_probe(_BrokenEngine())  # type: ignore[arg-type]
    with pytest.raises(ConnectionRefusedError):
        await probe()


class _FakeRedis:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail
        self.pinged = False

    async def ping(self) -> bool:
        self.pinged = True
        if self._fail:
            raise ConnectionError("redis unreachable")
        return True


async def test_redis_probe_pings_the_client() -> None:
    redis = _FakeRedis()
    probe = redis_probe(redis)  # type: ignore[arg-type]

    await probe()

    assert redis.pinged is True


async def test_redis_probe_raises_when_ping_fails() -> None:
    redis = _FakeRedis(fail=True)
    probe = redis_probe(redis)  # type: ignore[arg-type]

    with pytest.raises(ConnectionError):
        await probe()
