"""Readiness probe factories for the production infrastructure.

Each factory returns a zero-argument async callable that raises on failure
and returns ``None`` on success; ``GET /health/ready`` runs every probe
registered on ``app.state.readiness_checks`` and reports the aggregate.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import text

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from redis.asyncio import Redis
    from sqlalchemy.ext.asyncio import AsyncEngine


def database_probe(engine: AsyncEngine) -> Callable[[], Awaitable[None]]:
    """Return a probe that runs ``SELECT 1`` against *engine*."""

    async def database() -> None:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    return database


def redis_probe(redis: Redis) -> Callable[[], Awaitable[None]]:
    """Return a probe that pings *redis*."""

    async def redis_check() -> None:
        await redis.ping()

    return redis_check


__all__ = ["database_probe", "redis_probe"]
