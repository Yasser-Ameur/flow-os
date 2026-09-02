"""Tests for the OAuth2 authorization-code authorize/callback endpoints.

These routes are not wired into ``create_app`` in production (see
``flowforge.presentation.main``); tests mount the router explicitly onto a
fresh app and override its two seams (the pending-state store and the http
transport used for the token exchange) for isolation and determinism.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.config import Settings
from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.identity import Role
from flowforge.domain.ids import CredentialId
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.api.oauth2 import (
    PendingAuthorizationStore,
    get_oauth2_http_transport,
    get_pending_authorization_store,
)
from flowforge.presentation.api.oauth2 import (
    router as oauth2_router,
)
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from fastapi import FastAPI


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


def _app(
    transport: httpx.AsyncBaseTransport | None = None,
    *,
    settings: Settings | None = None,
) -> FastAPI:
    app = create_app(hasher=_hasher(), settings=settings)
    app.include_router(oauth2_router)
    # One store instance per test app: the authorize call and the callback
    # that follows it must see the same pending state.
    store = PendingAuthorizationStore()
    app.dependency_overrides[get_pending_authorization_store] = lambda: store
    if transport is not None:
        app.dependency_overrides[get_oauth2_http_transport] = lambda: transport
    return app


async def _operator_token(client: AsyncClient, app: FastAPI) -> str:
    await app.state.auth.create_user(
        email="alice@example.com", password="s3cret-password", roles=[Role.OPERATOR]
    )
    response = await client.post(
        "/auth/login", json={"email": "alice@example.com", "password": "s3cret-password"}
    )
    return str(response.json()["token"])


async def _store_auth_code_credential(app: FastAPI, **overrides: str) -> CredentialId:
    payload = {
        "authorization_url": "https://auth.example.com/authorize",
        "token_url": "https://auth.example.com/token",
        "client_id": "id123",
        "client_secret": "sh#-secret",
    }
    payload.update(overrides)
    credential_id = CredentialId(uuid4())
    await app.state.credentials.save(
        Credential(
            credential_id=credential_id,
            name="google-drive",
            credential_type=CredentialType.OAUTH2_AUTHORIZATION_CODE,
            payload=payload,
        )
    )
    return credential_id


async def test_authorize_returns_pkce_authorization_url() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app, scope="drive.readonly")

        response = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )

    assert response.status_code == 200
    authorization_url = response.json()["authorization_url"]
    assert authorization_url.startswith("https://auth.example.com/authorize?")
    query = parse_qs(urlsplit(authorization_url).query)
    assert query["response_type"] == ["code"]
    assert query["client_id"] == ["id123"]
    assert query["redirect_uri"] == ["http://localhost:5173/oauth2/callback"]
    assert query["scope"] == ["drive.readonly"]
    assert query["code_challenge_method"] == ["S256"]
    assert len(query["state"][0]) > 10
    assert len(query["code_challenge"][0]) > 10


async def test_authorize_requires_credential_write_permission() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await app.state.auth.create_user(email="viewer@example.com", password="s3cret-password")
        response = await client.post(
            "/auth/login", json={"email": "viewer@example.com", "password": "s3cret-password"}
        )
        token = response.json()["token"]
        credential_id = await _store_auth_code_credential(app)

        response = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )

    assert response.status_code == 403


async def test_authorize_rejects_non_authorization_code_credential() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        token = await _operator_token(client, app)
        credential_id = CredentialId(uuid4())
        await app.state.credentials.save(
            Credential(
                credential_id=credential_id,
                name="bearer-cred",
                credential_type=CredentialType.BEARER,
                payload={"token": "x"},
            )
        )

        response = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )

    assert response.status_code == 422


async def test_callback_happy_path_stores_tokens_and_redirects() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = request.read().decode()
        assert "grant_type=authorization_code" in body
        assert "code=auth-code-123" in body
        return httpx.Response(
            200,
            json={
                "access_token": "tok-live",
                "refresh_token": "refresh-live",
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app)

        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

        assert response.status_code == 302
        assert response.headers["location"] == (
            f"http://localhost:5173/credentials?connected={credential_id}"
        )

        fetched = await client.get(
            f"/credentials/{credential_id}",
            headers={"Authorization": f"Bearer {token}"},
        )
    body = fetched.json()
    assert body["connected"] is True
    assert body["payload"]["access_token"] == "***"
    assert body["payload"]["refresh_token"] == "***"


async def test_authorize_and_callback_use_the_apps_configured_public_url() -> None:
    """create_app's Settings must be honored, not re-read from the environment.

    Regression test: the endpoints used to call Settings.from_env() directly
    on every request, ignoring whatever Settings object create_app was
    actually given.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "tok-live", "expires_in": 3600})

    custom_settings = Settings(public_url="https://flows.example")
    app = _app(transport=httpx.MockTransport(handler), settings=custom_settings)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app)

        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        query = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)
        assert query["redirect_uri"] == ["https://flows.example/oauth2/callback"]
        state = query["state"][0]

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 302
    assert response.headers["location"] == (
        f"https://flows.example/credentials?connected={credential_id}"
    )


async def test_callback_records_an_audit_event_under_the_authorizing_user() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "tok-live", "expires_in": 3600})

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app)

        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]

        await client.get("/oauth2/callback", params={"code": "auth-code-123", "state": state})

        audit_response = await client.get(
            "/audit",
            params={"action": "credential.connect"},
            headers={"Authorization": f"Bearer {token}"},
        )

    assert audit_response.status_code == 200
    entries = audit_response.json()
    assert any(entry["resource_id"] == str(credential_id) for entry in entries)
    operator = await app.state.auth.user_from_token(token)
    matching = next(entry for entry in entries if entry["resource_id"] == str(credential_id))
    assert matching["actor_id"] == str(operator.id)


async def test_callback_unknown_state_returns_400() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            "/oauth2/callback", params={"code": "abc", "state": "does-not-exist"}
        )

    assert response.status_code == 400


async def test_callback_expired_state_returns_400() -> None:
    calls = {"now": 0.0}

    def clock() -> float:
        return calls["now"]

    app = _app()
    app.dependency_overrides[get_pending_authorization_store] = lambda: PendingAuthorizationStore(
        clock=clock
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app)

        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]

        calls["now"] = 10_000.0  # past the 600s TTL
        response = await client.get("/oauth2/callback", params={"code": "abc", "state": state})

    assert response.status_code == 400


async def test_callback_provider_error_redirects_with_error_preserved() -> None:
    app = _app()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        response = await client.get(
            "/oauth2/callback", params={"error": "access_denied", "state": "irrelevant"}
        )

    assert response.status_code == 302
    assert response.headers["location"] == "http://localhost:5173/credentials?error=access_denied"


@pytest.mark.parametrize("status_code", [401, 500])
async def test_callback_token_exchange_failure_redirects_with_error(status_code: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json={"error": "boom"})

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app)

        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 302
    assert response.headers["location"] == (
        "http://localhost:5173/credentials?error=token_exchange_failed"
    )


async def _authorized_state(
    client: AsyncClient, app: FastAPI, token: str
) -> tuple[CredentialId, str]:
    credential_id = await _store_auth_code_credential(app)
    authorize = await client.post(
        f"/credentials/{credential_id}/oauth2/authorize",
        headers={"Authorization": f"Bearer {token}"},
    )
    state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]
    return credential_id, state


async def test_authorize_unknown_credential_returns_404() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        token = await _operator_token(client, app)

        response = await client.post(
            f"/credentials/{uuid4()}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )

    assert response.status_code == 404


async def test_callback_missing_code_returns_400() -> None:
    app = _app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/oauth2/callback", params={"state": "some-state"})

    assert response.status_code == 400
    assert response.json()["detail"] == "missing code or state"


async def test_callback_credential_deleted_after_authorize_returns_400() -> None:
    app = _app()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id, state = await _authorized_state(client, app, token)
        await app.state.credentials.delete(credential_id)

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 400
    assert response.json()["detail"] == "credential no longer exists"


async def test_callback_rejects_unsafe_token_url() -> None:
    app = _app()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        credential_id = await _store_auth_code_credential(app, token_url="http://127.0.0.1/token")
        authorize = await client.post(
            f"/credentials/{credential_id}/oauth2/authorize",
            headers={"Authorization": f"Bearer {token}"},
        )
        state = parse_qs(urlsplit(authorize.json()["authorization_url"]).query)["state"][0]

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 400
    assert "invalid token_url" in response.json()["detail"]


async def test_callback_token_exchange_transport_error_redirects_with_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        _credential_id, state = await _authorized_state(client, app, token)

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 302
    assert response.headers["location"] == (
        "http://localhost:5173/credentials?error=token_exchange_failed"
    )


async def test_callback_non_json_token_response_redirects_with_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"not json", headers={"content-type": "text/plain"})

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        _credential_id, state = await _authorized_state(client, app, token)

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 302
    assert response.headers["location"] == (
        "http://localhost:5173/credentials?error=token_exchange_failed"
    )


async def test_callback_missing_access_token_redirects_with_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"token_type": "Bearer"})

    app = _app(transport=httpx.MockTransport(handler))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        token = await _operator_token(client, app)
        _credential_id, state = await _authorized_state(client, app, token)

        response = await client.get(
            "/oauth2/callback", params={"code": "auth-code-123", "state": state}
        )

    assert response.status_code == 302
    assert response.headers["location"] == (
        "http://localhost:5173/credentials?error=token_exchange_failed"
    )


def test_get_pending_authorization_store_returns_the_process_wide_singleton() -> None:
    from flowforge.presentation.api.oauth2 import get_pending_authorization_store as getter

    assert getter() is getter()


def test_pending_authorization_store_evicts_expired_entries_on_next_put() -> None:
    calls = {"now": 0.0}
    store = PendingAuthorizationStore(clock=lambda: calls["now"])

    store.put("state-1", credential_id=CredentialId(uuid4()), code_verifier="v1", actor_id=uuid4())
    calls["now"] = 10_000.0  # past the TTL
    store.put("state-2", credential_id=CredentialId(uuid4()), code_verifier="v2", actor_id=uuid4())

    assert store.pop("state-1") is None
    assert store.pop("state-2") is not None
