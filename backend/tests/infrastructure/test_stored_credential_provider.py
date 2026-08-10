"""Tests for the stored-credential provider adapter."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.repositories import (
    InMemoryCredentialRepository,
    StoredCredentialProvider,
)


async def _store(**named: dict[str, str]) -> InMemoryCredentialRepository:
    repository = InMemoryCredentialRepository()
    for name, payload in named.items():
        credential_type = payload.pop("$type", "api_key")
        await repository.save(
            Credential(
                credential_id=CredentialId(uuid4()),
                name=name,
                credential_type=CredentialType(credential_type),
                payload=payload,
            )
        )
    return repository


async def test_resolves_full_payload_without_scopes() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"value": "secret"}))
    assert await provider.resolve("notifly") == {"value": "secret"}


async def test_resolves_scoped_payload() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"value": "secret", "owner": "alice"}))
    assert await provider.resolve("notifly", scopes=("value",)) == {"value": "secret"}


async def test_unknown_credential_raises_key_error() -> None:
    provider = StoredCredentialProvider(await _store())
    with pytest.raises(KeyError):
        await provider.resolve("missing")


async def test_mismatched_type_is_unavailable() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"$type": "bearer", "value": "s"}))
    with pytest.raises(KeyError):
        await provider.resolve("notifly", credential_type="api_key")


async def test_matching_type_resolves() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"$type": "bearer", "value": "s"}))
    assert await provider.resolve("notifly", credential_type="bearer") == {"value": "s"}


async def test_type_is_ignored_when_not_required() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"$type": "bearer", "value": "s"}))
    assert await provider.resolve("notifly") == {"value": "s"}


async def test_scopes_only_include_present_keys() -> None:
    provider = StoredCredentialProvider(await _store(notifly={"value": "secret"}))
    assert await provider.resolve("notifly", scopes=("value", "missing")) == {"value": "secret"}
