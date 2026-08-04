"""Tests for the SQLAlchemy-backed user repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality (the SQL adapter rebuilds fresh domain objects instead of returning
stored references). ``list`` is deterministic alphabetical by email because
the row carries no insertion timestamp.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.identity import Role, User
from flowforge.domain.ids import UserId
from flowforge.infrastructure.persistence import SqlUserRepository

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _user(*, email: str = "alice@example.com") -> User:
    return User(id=UserId(uuid4()), email=email, roles=frozenset({Role.VIEWER}))


async def test_user_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlUserRepository(session_factory)
    user = _user()

    await repo.save(user, password_hash="pbkdf2$100000$AA$AA")

    assert await repo.get(user.id) == user


async def test_user_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlUserRepository(session_factory)

    with pytest.raises(KeyError):
        await repo.get(UserId(uuid4()))


async def test_user_get_by_email_normalizes_and_misses(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlUserRepository(session_factory)
    user = _user()
    await repo.save(user, password_hash="h")

    assert await repo.get_by_email(" ALICE@EXAMPLE.COM ") == user
    assert await repo.get_by_email("nobody@example.com") is None


async def test_user_credentials_expose_pair(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlUserRepository(session_factory)
    user = _user()
    await repo.save(user, password_hash="the-hash")

    assert await repo.credentials("alice@example.com") == (user, "the-hash")
    assert await repo.credentials("nobody@example.com") is None


async def test_user_list_returns_alphabetical_order(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlUserRepository(session_factory)
    first = _user()
    second = _user(email="bob@example.com")
    await repo.save(first, password_hash="h")
    await repo.save(second, password_hash="h")

    assert await repo.list() == (first, second)
