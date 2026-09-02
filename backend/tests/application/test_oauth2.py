"""Tests for the OAuth2 client-credentials exchanger and resolving provider."""

from __future__ import annotations

import asyncio
import base64
from typing import TYPE_CHECKING
from uuid import uuid4

import httpx
import pytest

from flowforge.application.credentials import CredentialResolutionError, resolve_credentials
from flowforge.application.oauth2 import (
    ClientCredentialsExchanger,
    OAuth2ResolvingCredentialProvider,
)
from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.repositories import (
    InMemoryCredentialRepository,
    StoredCredentialProvider,
)
from flowforge_contracts.capability import CredentialRequirement

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


def _credential(*, name: str = "oauth-app", **payload: str) -> Credential:
    return Credential(
        credential_id=CredentialId(uuid4()),
        name=name,
        credential_type=CredentialType.OAUTH2_CLIENT_CREDENTIALS,
        payload=payload
        or {
            "token_url": "https://auth.example.com/token",
            "client_id": "id123",
            "client_secret": "sh#-secret",
        },
    )


class _Clock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


def _ok_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        200, json={"access_token": "tok-1", "token_type": "Bearer", "expires_in": 100}
    )


async def test_exchange_returns_token_and_type_using_basic_auth() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers["authorization"]
        seen["body"] = request.read().decode()
        return httpx.Response(
            200, json={"access_token": "abc", "token_type": "Bearer", "expires_in": 3600}
        )

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    token, token_type = await exchanger.access_token(_credential())

    assert token == "abc"
    assert token_type == "Bearer"
    scheme, encoded = str(seen["auth"]).split(" ", 1)
    assert scheme == "Basic"
    assert base64.b64decode(encoded).decode() == "id123:sh%23-secret"
    assert "grant_type=client_credentials" in str(seen["body"])


async def test_basic_auth_header_percent_encodes_reserved_characters() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers["authorization"]
        return httpx.Response(200, json={"access_token": "abc"})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    await exchanger.access_token(
        _credential(
            token_url="https://auth.example.com/token",
            client_id="id123",
            client_secret="s+e&c=r t",
        )
    )

    scheme, encoded = str(seen["auth"]).split(" ", 1)
    assert scheme == "Basic"
    decoded = base64.b64decode(encoded).decode()
    assert decoded == "id123:s%2Be%26c%3Dr%20t"


async def test_scope_and_audience_included_when_present() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["body"] = request.read().decode()
        return httpx.Response(200, json={"access_token": "abc"})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    await exchanger.access_token(
        _credential(
            token_url="https://auth.example.com/token",
            client_id="id",
            client_secret="secret",
            scope="read write",
            audience="https://api.example.com",
        )
    )
    body = str(seen["body"])
    assert "scope=read+write" in body
    assert "audience=https%3A%2F%2Fapi.example.com" in body


async def test_token_cached_until_near_expiry() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"access_token": f"tok-{calls}", "expires_in": 100})

    clock = _Clock(0.0)
    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler), clock=clock)
    credential = _credential()

    first = await exchanger.access_token(credential)
    clock.now = 69.0  # 100 - 30 - 1: still cached
    second = await exchanger.access_token(credential)

    assert first == second == ("tok-1", "Bearer")
    assert calls == 1


async def test_reexchanges_after_expiry_safety_margin() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"access_token": f"tok-{calls}", "expires_in": 100})

    clock = _Clock(0.0)
    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler), clock=clock)
    credential = _credential()

    await exchanger.access_token(credential)
    clock.now = 71.0  # past 100 - 30
    token, _ = await exchanger.access_token(credential)

    assert token == "tok-2"
    assert calls == 2


async def test_concurrent_cold_resolutions_share_one_exchange() -> None:
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)  # let both callers reach the miss path first
        return httpx.Response(200, json={"access_token": f"tok-{calls}", "expires_in": 100})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    credential = _credential()

    first, second = await asyncio.gather(
        exchanger.access_token(credential), exchanger.access_token(credential)
    )

    assert first == second
    assert calls == 1


async def test_missing_expires_in_cached_for_sixty_seconds() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"access_token": f"tok-{calls}"})

    clock = _Clock(0.0)
    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler), clock=clock)
    credential = _credential()

    await exchanger.access_token(credential)
    clock.now = 59.0
    still_cached, _ = await exchanger.access_token(credential)
    clock.now = 61.0
    refreshed, _ = await exchanger.access_token(credential)

    assert still_cached == "tok-1"
    assert refreshed == "tok-2"
    assert calls == 2


async def test_non_2xx_response_raises_without_leaking_secret() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "invalid_client"})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    with pytest.raises(CredentialResolutionError) as excinfo:
        await exchanger.access_token(_credential())

    message = str(excinfo.value)
    assert "oauth-app" in message
    assert "401" in message
    assert "sh#-secret" not in message


async def test_server_error_raises_credential_resolution_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="boom")

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    with pytest.raises(CredentialResolutionError, match="500"):
        await exchanger.access_token(_credential())


async def test_missing_access_token_in_body_raises() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"token_type": "Bearer"})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    with pytest.raises(CredentialResolutionError, match="no access_token"):
        await exchanger.access_token(_credential())


async def test_network_error_raises_credential_resolution_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    with pytest.raises(CredentialResolutionError, match="oauth-app"):
        await exchanger.access_token(_credential())


async def test_ssrf_rejected_token_url_raises_without_network_call() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, json={"access_token": "x"})

    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(handler))
    credential = _credential(
        token_url="http://127.0.0.1/token", client_id="id", client_secret="secret"
    )

    with pytest.raises(CredentialResolutionError, match="token_url"):
        await exchanger.access_token(credential)
    assert called is False


class _StaticProvider:
    """A CredentialProvider stub for non-oauth2 delegation checks."""

    def __init__(self, payload: Mapping[str, str]) -> None:
        self._payload = payload
        self.calls: list[tuple[str, Sequence[str], str | None]] = []

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        self.calls.append((credential_name, tuple(scopes), credential_type))
        return self._payload


async def test_provider_delegates_non_oauth2_types_to_inner() -> None:
    inner = _StaticProvider({"key": "value"})
    repository = InMemoryCredentialRepository()
    provider = OAuth2ResolvingCredentialProvider(
        inner, repository, ClientCredentialsExchanger(transport=httpx.MockTransport(_ok_handler))
    )

    result = await provider.resolve("api-key-cred", credential_type="api_key")

    assert result == {"key": "value"}
    assert inner.calls == [("api-key-cred", (), "api_key")]


async def test_provider_exchanges_oauth2_credential_end_to_end() -> None:
    repository = InMemoryCredentialRepository()
    credential = _credential(name="stripe")
    await repository.save(credential)
    inner = StoredCredentialProvider(repository)
    exchanger = ClientCredentialsExchanger(transport=httpx.MockTransport(_ok_handler))
    provider = OAuth2ResolvingCredentialProvider(inner, repository, exchanger)

    resolved = await provider.resolve("stripe", credential_type="oauth2_client_credentials")

    assert resolved["access_token"] == "tok-1"
    assert resolved["token_type"] == "Bearer"
    assert "client_secret" not in resolved
    assert resolved["client_id"] == "id123"


async def test_provider_scopes_oauth2_result() -> None:
    repository = InMemoryCredentialRepository()
    credential = _credential(name="stripe")
    await repository.save(credential)
    inner = StoredCredentialProvider(repository)
    provider = OAuth2ResolvingCredentialProvider(
        inner, repository, ClientCredentialsExchanger(transport=httpx.MockTransport(_ok_handler))
    )

    resolved = await provider.resolve("stripe", scopes=("access_token",))

    assert resolved == {"access_token": "tok-1"}


async def test_resolve_credentials_end_to_end_through_resolving_provider() -> None:
    repository = InMemoryCredentialRepository()
    await repository.save(_credential(name="stripe"))
    provider = OAuth2ResolvingCredentialProvider(
        StoredCredentialProvider(repository),
        repository,
        ClientCredentialsExchanger(transport=httpx.MockTransport(_ok_handler)),
    )
    requirement = CredentialRequirement(
        name="stripe", credential_type="oauth2_client_credentials", scopes=(), optional=False
    )

    resolved = await resolve_credentials(provider, [requirement])

    assert resolved["stripe"]["access_token"] == "tok-1"
    assert "client_secret" not in resolved["stripe"]


async def test_provider_unknown_credential_falls_back_to_inner_key_error() -> None:
    repository = InMemoryCredentialRepository()
    inner = StoredCredentialProvider(repository)
    provider = OAuth2ResolvingCredentialProvider(
        inner, repository, ClientCredentialsExchanger(transport=httpx.MockTransport(_ok_handler))
    )

    with pytest.raises(KeyError):
        await provider.resolve("missing")
