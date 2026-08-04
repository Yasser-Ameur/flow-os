"""Tests for the SQLAlchemy-backed credential repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality (the SQL adapter rebuilds fresh domain objects instead of returning
stored references). Payload values are persisted verbatim and never masked
here — masking belongs to the API boundary.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.persistence import SqlCredentialRepository

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _credential(
    *,
    name: str = "github",
    created_at: datetime = datetime(2026, 1, 1, tzinfo=UTC),
) -> Credential:
    return Credential(
        credential_id=CredentialId(uuid4()),
        name=name,
        credential_type=CredentialType.BEARER,
        payload={"token": "s3cret"},
        created_at=created_at,
        updated_at=created_at,
    )


async def test_credential_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlCredentialRepository(session_factory)
    credential = _credential()

    await repo.save(credential)

    assert await repo.get(credential.credential_id) == credential


async def test_credential_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlCredentialRepository(session_factory)

    with pytest.raises(KeyError):
        await repo.get(CredentialId(uuid4()))


async def test_credential_save_replaces_by_id(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlCredentialRepository(session_factory)
    credential = _credential()
    replacement = Credential(
        credential_id=credential.credential_id,
        name="github-v2",
        credential_type=credential.credential_type,
        payload={"token": "new"},
    )

    await repo.save(credential)
    await repo.save(replacement)

    stored = await repo.get(credential.credential_id)
    assert stored.name == replacement.name
    assert stored.payload == replacement.payload
    assert stored.created_at == credential.created_at
    assert stored.updated_at == replacement.updated_at


async def test_credential_delete_removes_and_missing_raises(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlCredentialRepository(session_factory)
    credential = _credential()
    await repo.save(credential)

    await repo.delete(credential.credential_id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(credential.credential_id)


async def test_credential_list_returns_creation_order(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlCredentialRepository(session_factory)
    first = _credential(name="github")
    second = _credential(
        name="slack",
        created_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)
