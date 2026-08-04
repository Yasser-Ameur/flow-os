"""Shared fixtures for infrastructure tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from sqlalchemy.pool import StaticPool

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.infrastructure.db import Base, create_engine, create_session_factory

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest.fixture
async def db_engine() -> AsyncIterator[AsyncEngine]:
    """Provide an in-memory SQLite engine with every table created."""
    engine = create_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest.fixture
async def session_factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Provide a session factory bound to the in-memory SQLite engine."""
    return create_session_factory(db_engine)
