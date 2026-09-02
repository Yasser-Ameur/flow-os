"""Tests for the credential endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.identity import Role

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient


async def _create_user(
    app: FastAPI,
    *,
    email: str = "alice@example.com",
    roles: list[Role] | None = None,
) -> None:
    await app.state.auth.create_user(
        email=email,
        password="s3cret-password",
        roles=roles or [],
    )


async def _token(client: AsyncClient, *, email: str = "alice@example.com") -> str:
    response = await client.post(
        "/auth/login",
        json={"email": email, "password": "s3cret-password"},
    )
    return response.json()["token"]


async def _create_credential(
    client: AsyncClient,
    token: str,
    *,
    name: str = "github",
    payload: dict[str, str] | None = None,
) -> object:
    return await client.post(
        "/credentials",
        json={
            "name": name,
            "credential_type": "bearer",
            "payload": payload or {"token": "s3cret-token"},
        },
        headers={"Authorization": f"Bearer {token}"},
    )


async def test_operator_can_create_and_read_masked_credential(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    created = await _create_credential(client, token)

    assert created.status_code == 201
    payload = created.json()
    assert payload["name"] == "github"
    assert payload["credential_type"] == "bearer"
    assert payload["payload"] == {"token": "***"}
    assert payload["credential_id"]

    fetched = await client.get(
        f"/credentials/{payload['credential_id']}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert fetched.status_code == 200
    assert fetched.json()["payload"] == {"token": "***"}


async def test_credential_list_is_summaries(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)
    await _create_credential(client, token)
    await _create_credential(client, token, name="slack", payload={"key": "k"})

    response = await client.get("/credentials", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    entries = response.json()
    assert [entry["name"] for entry in entries] == ["github", "slack"]
    assert all("payload" not in entry for entry in entries)


async def test_credential_create_validates_payload(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    empty = await client.post(
        "/credentials",
        json={"name": "github", "credential_type": "bearer", "payload": {}},
        headers={"Authorization": f"Bearer {token}"},
    )

    assert empty.status_code == 422


async def test_credential_get_missing_returns_404(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.get(
        f"/credentials/{uuid4()}",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 404


async def test_operator_can_delete_credential(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)
    created = await _create_credential(client, token)
    credential_id = created.json()["credential_id"]

    deleted = await client.delete(
        f"/credentials/{credential_id}",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert deleted.status_code == 204
    fetched = await client.get(
        f"/credentials/{credential_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert fetched.status_code == 404


async def test_oauth2_credential_create_and_read_redacts_client_secret(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    created = await client.post(
        "/credentials",
        json={
            "name": "stripe-oauth",
            "credential_type": "oauth2_client_credentials",
            "payload": {
                "token_url": "https://auth.example.com/token",
                "client_id": "id123",
                "client_secret": "sh#-secret",
                "scope": "read write",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert created.status_code == 201
    body = created.json()
    assert body["credential_type"] == "oauth2_client_credentials"
    assert body["payload"]["client_secret"] == "***"
    assert "sh#-secret" not in created.text

    fetched = await client.get(
        f"/credentials/{body['credential_id']}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert fetched.json()["payload"]["client_secret"] == "***"


async def test_oauth2_credential_requires_token_url_client_id_and_secret(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.post(
        "/credentials",
        json={
            "name": "stripe-oauth",
            "credential_type": "oauth2_client_credentials",
            "payload": {"token_url": "https://auth.example.com/token"},
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422


async def test_oauth2_credential_rejects_unsafe_token_url(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.post(
        "/credentials",
        json={
            "name": "stripe-oauth",
            "credential_type": "oauth2_client_credentials",
            "payload": {
                "token_url": "http://127.0.0.1/token",
                "client_id": "id",
                "client_secret": "secret",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422


async def test_bearer_credential_read_reports_connected_as_none(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)
    created = await _create_credential(client, token)

    assert created.json()["connected"] is None


async def test_oauth2_authorization_code_credential_reports_connected_false_before_connecting(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    created = await client.post(
        "/credentials",
        json={
            "name": "google-drive",
            "credential_type": "oauth2_authorization_code",
            "payload": {
                "authorization_url": "https://accounts.example.com/authorize",
                "token_url": "https://accounts.example.com/token",
                "client_id": "id123",
                "client_secret": "sh#-secret",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert created.status_code == 201
    body = created.json()
    assert body["connected"] is False
    assert body["payload"]["client_secret"] == "***"


async def test_oauth2_authorization_code_requires_authorization_url(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.post(
        "/credentials",
        json={
            "name": "google-drive",
            "credential_type": "oauth2_authorization_code",
            "payload": {
                "token_url": "https://accounts.example.com/token",
                "client_id": "id123",
                "client_secret": "sh#-secret",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422


async def test_oauth2_authorization_code_rejects_unsafe_authorization_url(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.post(
        "/credentials",
        json={
            "name": "google-drive",
            "credential_type": "oauth2_authorization_code",
            "payload": {
                "authorization_url": "http://127.0.0.1/authorize",
                "token_url": "https://accounts.example.com/token",
                "client_id": "id123",
                "client_secret": "sh#-secret",
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422


async def test_credential_delete_missing_returns_404(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)

    response = await client.delete(
        f"/credentials/{uuid4()}",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 404


async def test_credentials_require_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/credentials")

    assert response.status_code == 401


async def test_viewer_cannot_read_credentials(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)  # viewer lacks credential.read
    token = await _token(client)

    response = await client.get("/credentials", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 403
    assert "credential.read" in response.json()["detail"]


async def test_viewer_cannot_write_credentials(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)  # viewer lacks credential.write
    token = await _token(client)

    response = await _create_credential(client, token)

    assert response.status_code == 403
    assert "credential.write" in response.json()["detail"]


async def test_credential_changes_are_audited(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.OPERATOR])
    token = await _token(client)
    created = await _create_credential(client, token)
    credential_id = created.json()["credential_id"]
    await client.delete(
        f"/credentials/{credential_id}",
        headers={"Authorization": f"Bearer {token}"},
    )

    response = await client.get(
        "/audit",
        params={"action": "credential.create"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 200
    assert any(entry["resource_id"] == credential_id for entry in response.json())

    response = await client.get(
        "/audit",
        params={"action": "credential.delete"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert any(entry["resource_id"] == credential_id for entry in response.json())
