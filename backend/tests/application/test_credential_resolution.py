"""Tests for scoped credential resolution."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from flowforge.application.credentials import (
    CredentialResolutionError,
    credential_reference,
    resolve_credentials,
    resolve_credentials_for_config,
)
from flowforge_contracts.capability import CredentialRequirement

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


class _FakeProvider:
    """A CredentialProvider port that serves from an in-memory dict."""

    def __init__(self, store: Mapping[str, Mapping[str, str]]) -> None:
        self._store = store
        self.requests: list[tuple[str, Sequence[str], str | None]] = []

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        self.requests.append((credential_name, tuple(scopes), credential_type))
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
    assert provider.requests == [("key", ("value",), "api_key")]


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


async def test_credential_reference_defaults_to_requirement_name() -> None:
    requirements = [_requirement("key"), _requirement("token")]
    assert credential_reference(requirements, {}) == {"key": "key", "token": "token"}


async def test_credential_reference_string_names_every_requirement() -> None:
    requirements = [_requirement("key")]
    assert credential_reference(requirements, {"credential": "notifly-prod"}) == {
        "key": "notifly-prod"
    }


async def test_credential_reference_mapping_names_each_requirement() -> None:
    requirements = [_requirement("key"), _requirement("token")]
    assert credential_reference(
        requirements, {"credential": {"key": "notifly-prod", "token": "github-prod"}}
    ) == {"key": "notifly-prod", "token": "github-prod"}


async def test_credential_reference_blank_string_falls_back_to_default() -> None:
    requirements = [_requirement("key")]
    assert credential_reference(requirements, {"credential": "  "}) == {"key": "key"}


async def test_credential_reference_rejects_blank_mapping_entry() -> None:
    requirements = [_requirement("key")]
    with pytest.raises(CredentialResolutionError, match="non-empty string"):
        credential_reference(requirements, {"credential": {"key": ""}})


async def test_credential_reference_rejects_non_string_non_mapping() -> None:
    requirements = [_requirement("key")]
    with pytest.raises(CredentialResolutionError, match="must be a stored credential name"):
        credential_reference(requirements, {"credential": 42})


async def test_resolve_for_config_string_reference() -> None:
    provider = _FakeProvider({"notifly-prod": {"value": "secret"}})
    resolved = await resolve_credentials_for_config(
        provider, [_requirement("api_key")], config={"credential": "notifly-prod"}
    )
    assert resolved == {"api_key": {"value": "secret"}}
    assert provider.requests == [("notifly-prod", (), "api_key")]


async def test_resolve_for_config_missing_required_reference_raises() -> None:
    provider = _FakeProvider({})
    with pytest.raises(CredentialResolutionError, match="notifly-prod"):
        await resolve_credentials_for_config(
            provider, [_requirement("api_key")], config={"credential": "notifly-prod"}
        )
