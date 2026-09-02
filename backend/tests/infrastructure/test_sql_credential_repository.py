"""Tests for the SQLAlchemy-backed credential repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality (the SQL adapter rebuilds fresh domain objects instead of returning
stored references). Payloads are encrypted at rest with a
:class:`FernetSecretCipher`, so the row never contains plaintext and reading
fails closed when the decryption key does not match.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.models import CredentialRow
from flowforge.infrastructure.persistence import SqlCredentialRepository
from flowforge.infrastructure.secrets import (
    CIPHERTEXT_FIELD,
    FernetSecretCipher,
    SecretEncryptionError,
)

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

KEY = "4zRaDQdNzbGm8MCLEkQ0Qvq1GDA3GkXloi4p-EMvQ7M="
OTHER_KEY = "MOwZkkuCjY_7etbaVuyKQpGyp3bRJW76D2pHUvceMRA="


@pytest.fixture
def cipher() -> FernetSecretCipher:
    return FernetSecretCipher(KEY)


def _credential(
    *,
    name: str = "github",
    payload: dict[str, str] | None = None,
    created_at: datetime = datetime(2026, 1, 1, tzinfo=UTC),
) -> Credential:
    return Credential(
        credential_id=CredentialId(uuid4()),
        name=name,
        credential_type=CredentialType.BEARER,
        payload=payload if payload is not None else {"token": "s3cret"},
        created_at=created_at,
        updated_at=created_at,
    )


async def test_credential_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential()

    await repo.save(credential)

    assert await repo.get(credential.credential_id) == credential


async def test_credential_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)

    with pytest.raises(KeyError):
        await repo.get(CredentialId(uuid4()))


async def test_credential_save_replaces_by_id(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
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
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential()
    await repo.save(credential)

    await repo.delete(credential.credential_id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(credential.credential_id)


async def test_credential_list_returns_creation_order(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    first = _credential(name="github")
    second = _credential(
        name="slack",
        created_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


async def test_compare_and_swap_payload_applies_when_access_token_matches(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential(payload={"access_token": "tok-1", "refresh_token": "r1"})
    await repo.save(credential)

    applied = await repo.compare_and_swap_payload(
        credential.credential_id,
        expected_access_token="tok-1",
        payload={"access_token": "tok-2"},
        updated_at=datetime(2026, 1, 3, tzinfo=UTC),
    )

    assert applied is True
    stored = await repo.get(credential.credential_id)
    assert stored.payload == {"access_token": "tok-2"}
    assert stored.updated_at == datetime(2026, 1, 3, tzinfo=UTC)


async def test_compare_and_swap_payload_rejected_when_value_moved(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential(payload={"access_token": "tok-1", "refresh_token": "r1"})
    await repo.save(credential)

    applied = await repo.compare_and_swap_payload(
        credential.credential_id,
        expected_access_token="stale-value",
        payload={"access_token": "tok-2"},
        updated_at=datetime(2026, 1, 3, tzinfo=UTC),
    )

    assert applied is False
    stored = await repo.get(credential.credential_id)
    assert stored.payload == {"access_token": "tok-1", "refresh_token": "r1"}


async def test_compare_and_swap_payload_rejected_for_unknown_credential(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)

    applied = await repo.compare_and_swap_payload(
        CredentialId(uuid4()),
        expected_access_token="anything",
        payload={"access_token": "tok-2"},
        updated_at=datetime(2026, 1, 3, tzinfo=UTC),
    )

    assert applied is False


async def test_credential_payload_is_encrypted_at_rest(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential(payload={"token": "s3cret-value"})
    await repo.save(credential)

    async with session_factory() as session:
        row = await session.get(CredentialRow, credential.credential_id)

    assert row is not None
    assert row.payload != {"token": "s3cret-value"}
    assert CIPHERTEXT_FIELD in row.payload
    assert all("s3cret-value" not in str(value) for value in row.payload.values())
    assert cipher.decrypt_payload(row.payload) == {"token": "s3cret-value"}


async def test_credential_read_fails_closed_with_wrong_key(
    session_factory: async_sessionmaker[AsyncSession],
    cipher: FernetSecretCipher,
) -> None:
    repo = SqlCredentialRepository(session_factory, cipher)
    credential = _credential()
    await repo.save(credential)

    wrong_key_repo = SqlCredentialRepository(session_factory, FernetSecretCipher(OTHER_KEY))

    with pytest.raises(SecretEncryptionError):
        await wrong_key_repo.get(credential.credential_id)
