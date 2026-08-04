"""Tests for scoped credential resolution."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from flowforge.application.credentials import (
    CredentialResolutionError,
    resolve_credentials,
)
from flowforge_contracts.capability import CredentialRequirement

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


class _FakeProvider:
    """A CredentialProvider port that serves from an in-memory dict."""

    def __init__(self, store: Mapping[str, Mapping[str, str]]) -> None:
        self._store = store
        self.requests: list[tuple[str, Sequence[str]]] = []

    async def resolve(
        self, credential_name: str, *, scopes: Sequence[str] = ()
    ) -> Mapping[str, str]:
        self.requests.append((credential_name, tuple(scopes)))
        if credential_name not in self._store:
            raise KeyError(credential_name)
        payload = self._store[credential_name]
        if not scopes:
            return payload
        return {key: payload[key] for key in scopes if key in payload}


def _requirement(
    name: str, *, scopes: Sequence[str] = (), optional: bool = False
) -> CredentialRequirement:
    return CredentialRequirement(
        name=name, credential_type="api_key", scopes=scopes, optional=optional
    )


async def test_resolves_full_payload_without_scopes() -> None:
    provider = _FakeProvider({"key": {"value": "secret"}})
    resolved = await resolve_credentials(provider, [_requirement("key")])
    assert resolved == {"key": {"value": "secret"}}


async def test_resolves_scoped_payload() -> None:
    provider = _FakeProvider({"key": {"value": "secret", "owner": "alice"}})
    resolved = await resolve_credentials(provider, [_requirement("key", scopes=("value",))])
    assert resolved == {"key": {"value": "secret"}}
    assert provider.requests == [("key", ("value",))]


async def test_missing_optional_credential_is_omitted() -> None:
    provider = _FakeProvider({})
    resolved = await resolve_credentials(
        provider,
        [
            _requirement("missing", optional=True),
            _requirement("also_missing", optional=True),
        ],
    )
    assert resolved == {}


async def test_missing_required_credential_raises() -> None:
    provider = _FakeProvider({})
    with pytest.raises(CredentialResolutionError, match="required credential 'key'"):
        await resolve_credentials(provider, [_requirement("key")])


async def test_missing_required_raises_even_alongside_optional() -> None:
    provider = _FakeProvider({})
    with pytest.raises(CredentialResolutionError):
        await resolve_credentials(
            provider,
            [_requirement("present", optional=True), _requirement("key")],
        )


async def test_multiple_requirements_all_resolved() -> None:
    provider = _FakeProvider({"key": {"value": "a"}, "token": {"value": "b"}})
    resolved = await resolve_credentials(provider, [_requirement("key"), _requirement("token")])
    assert resolved == {"key": {"value": "a"}, "token": {"value": "b"}}


async def test_empty_requirements_returns_empty() -> None:
    resolved = await resolve_credentials(_FakeProvider({}), [])
    assert resolved == {}
