"""SQLAlchemy-backed :class:`UserRepository` adapter.

Accounts are stored with their encoded password hash alongside the user.
``save`` is an upsert keyed on the user id; the normalized email is a unique
column so lookups by email use the index. The hash is only reachable through
:meth:`SqlUserRepository.credentials` — it is never attached to the domain
object surfaced by ``get``/``list``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import select

from flowforge.domain.identity import Role, User
from flowforge.domain.ids import UserId
from flowforge.infrastructure.models import UserRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _deserialize_user(row: UserRow) -> User:
    return User(
        id=UserId(row.id),
        email=row.email,
        roles=frozenset(Role(role) for role in row.roles),
        is_active=row.is_active,
    )


class SqlUserRepository:
    """A SQLAlchemy-backed store of accounts and their password hashes.

    Implements :class:`UserRepository`. ``list`` returns users in
    alphabetical email order (the row carries no insertion timestamp).
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save(self, user: User, *, password_hash: str) -> None:
        """Upsert ``user`` together with the encoded ``password_hash``."""
        roles = sorted(role.value for role in user.roles)
        async with self._session_factory() as session:
            row = await session.get(UserRow, user.id)
            if row is None:
                session.add(
                    UserRow(
                        id=user.id,
                        email=user.email,
                        password_hash=password_hash,
                        roles=roles,
                        is_active=user.is_active,
                    )
                )
            else:
                row.email = user.email
                row.password_hash = password_hash
                row.roles = roles
                row.is_active = user.is_active
            await session.commit()

    async def get(self, user_id: UserId) -> User:
        """Return the user with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = await session.get(UserRow, user_id)
        if row is None:
            raise KeyError(f"user {user_id} not found")
        return _deserialize_user(row)

    async def get_by_email(self, email: str) -> User | None:
        """Return the user with the given (normalized) email, if any."""
        normalized = email.strip().lower()
        async with self._session_factory() as session:
            row = (
                (await session.execute(select(UserRow).where(UserRow.email == normalized)))
                .scalars()
                .first()
            )
        return None if row is None else _deserialize_user(row)

    async def credentials(self, email: str) -> tuple[User, str] | None:
        """Return ``(user, password_hash)`` for the email, if the account exists."""
        normalized = email.strip().lower()
        async with self._session_factory() as session:
            row = (
                (await session.execute(select(UserRow).where(UserRow.email == normalized)))
                .scalars()
                .first()
            )
        if row is None:
            return None
        return _deserialize_user(row), row.password_hash

    async def list(self) -> Sequence[User]:
        """Return every stored user, in alphabetical email order."""
        async with self._session_factory() as session:
            rows = (await session.execute(select(UserRow).order_by(UserRow.email))).scalars()
            return tuple(_deserialize_user(row) for row in rows)
