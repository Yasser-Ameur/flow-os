"""Shared fixtures for infrastructure tests."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
from sqlalchemy.pool import StaticPool

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.infrastructure.db import Base, create_engine, create_session_factory

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

#: When set, the SQL repository suites also run against a real PostgreSQL
#: server, in addition to the SQLite path every developer runs by default.
POSTGRES_DSN = os.environ.get("FLOWOS_TEST_POSTGRES_DSN")

_ENGINE_KINDS = ["sqlite"] if not POSTGRES_DSN else ["sqlite", "postgres"]


@pytest.fixture(params=_ENGINE_KINDS)
async def db_engine(request: pytest.FixtureRequest) -> AsyncIterator[AsyncEngine]:
    """Provide an engine with every table created.

    Always parametrised over SQLite, the byte-identical default developers
    have always run; parametrised over PostgreSQL too when
    ``FLOWOS_TEST_POSTGRES_DSN`` is set, so the 0.2.0 SQL repositories are
    proven against the real store this suite targets in production.
    """
    if request.param == "postgres":
        engine = create_engine(POSTGRES_DSN)
    else:
        engine = create_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield engine
    if request.param == "postgres":
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.fixture
async def session_factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Provide a session factory bound to the in-memory SQLite engine."""
    return create_session_factory(db_engine)
