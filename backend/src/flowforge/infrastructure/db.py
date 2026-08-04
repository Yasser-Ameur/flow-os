"""SQLAlchemy 2.x async infrastructure.

This module owns the database seams for the persistence adapters: engine
creation, async session factories, and the declarative base shared by every
ORM model. It intentionally contains no business logic; repositories in this
package translate between ORM rows and the domain objects the application
layer owns.

Local development and tests default to a file-backed SQLite database through
``aiosqlite``; deployments override ``FLOWOS_DATABASE_URL`` (or the legacy
``FLOWFORGE_DATABASE_URL``) with a PostgreSQL URL (``postgresql+asyncpg://...``).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from flowforge.config import env_value

if TYPE_CHECKING:
    from sqlalchemy import Pool

DEFAULT_DATABASE_URL = "sqlite+aiosqlite:///flowos.db"


class Base(DeclarativeBase):
    """Declarative base for all FlowOS ORM models."""


def database_url() -> str:
    """Return the configured database URL.

    Reads ``FLOWOS_DATABASE_URL`` (or the legacy ``FLOWFORGE_DATABASE_URL``)
    and falls back to a local SQLite file so the application works out of the
    box without a database server.
    """
    return env_value("DATABASE_URL") or DEFAULT_DATABASE_URL


def create_engine(url: str | None = None, *, poolclass: type[Pool] | None = None) -> AsyncEngine:
    """Create an async SQLAlchemy engine for the given (or configured) URL.

    Args:
        url: Database URL; defaults to :func:`database_url`.
        poolclass: Optional connection pool override (for example
            ``StaticPool`` for in-memory SQLite in tests).
    """
    return create_async_engine(url or database_url(), poolclass=poolclass)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Return a session factory bound to ``engine``.

    Sessions created by the factory expire nothing on commit, so domain
    objects mapped from a session remain usable after the transaction closes.
    """
    return async_sessionmaker(bind=engine, expire_on_commit=False)


def ensure_utc(value: datetime) -> datetime:
    """Return ``value`` as a timezone-aware UTC datetime.

    SQLite does not persist the timezone offset, so datetimes read back from
    SQLite are naive. Domain objects are always timezone-aware; this helper
    reattaches UTC when the offset was lost.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
