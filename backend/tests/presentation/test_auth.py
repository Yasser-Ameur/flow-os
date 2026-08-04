"""Tests for the authentication endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flowforge.domain.identity import Role

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient

ADMIN_EMAIL = "admin@example.com"
ADMIN_PASSWORD = "s3cret-password"
USER_PASSWORD = "s3cret-password"


async def _bootstrap(client: AsyncClient, *, email: str = ADMIN_EMAIL) -> object:
    return await client.post("/auth/bootstrap", json={"email": email, "password": ADMIN_PASSWORD})


async def _admin_headers(client: AsyncClient) -> dict[str, str]:
    """Seed (or reuse) the admin account and return its bearer header."""
    response = await _bootstrap(client)
    assert response.status_code in (201, 409)
    token = await _login_token(client, email=ADMIN_EMAIL)
    return {"Authorization": f"Bearer {token}"}


async def _seed_user(
    app: FastAPI,
    *,
    email: str = "alice@example.com",
    roles: list[Role] | None = None,
) -> None:
    await app.state.auth.create_user(
        email=email,
        password=USER_PASSWORD,
        roles=roles or [],
    )


async def _create_user(
    client: AsyncClient,
    *,
    headers: dict[str, str],
    email: str = "alice@example.com",
    password: str = USER_PASSWORD,
    roles: list[str] | None = None,
) -> object:
    body = {"email": email, "password": password}
    if roles:
        body["roles"] = roles
    return await client.post("/auth/users", json=body, headers=headers)


async def _login(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = USER_PASSWORD,
) -> object:
    return await client.post("/auth/login", json={"email": email, "password": password})


async def _oauth2_login(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = USER_PASSWORD,
) -> object:
    return await client.post("/auth/token", data={"username": email, "password": password})


async def _login_token(client: AsyncClient, *, email: str = "alice@example.com") -> str:
    return (await _login(client, email=email)).json()["token"]


async def test_bootstrap_creates_admin_account(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _bootstrap(client)

    assert response.status_code == 201
    payload = response.json()
    assert payload["email"] == ADMIN_EMAIL
    assert payload["roles"] == ["admin"]
    assert payload["id"]

    login = await _login(client, email=ADMIN_EMAIL)
    assert login.status_code == 200
    assert login.json()["user"]["roles"] == ["admin"]


async def test_bootstrap_can_only_run_once(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _bootstrap(client)

    response = await _bootstrap(client, email="second@example.com")

    assert response.status_code == 409
    assert "already complete" in response.json()["detail"]


async def test_bootstrap_rejects_short_password(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.post(
        "/auth/bootstrap",
        json={"email": ADMIN_EMAIL, "password": "short"},
    )

    assert response.status_code == 422


async def test_create_user_requires_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.post(
        "/auth/users",
        json={"email": "alice@example.com", "password": USER_PASSWORD},
    )

    assert response.status_code == 401


async def test_viewer_cannot_create_user(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app)
    viewer_token = await _login_token(client)

    response = await _create_user(
        client,
        headers={"Authorization": f"Bearer {viewer_token}"},
        email="bob@example.com",
    )

    assert response.status_code == 403
    assert "user.manage" in response.json()["detail"]


async def test_create_user_returns_201_with_roles(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    headers = await _admin_headers(client)

    response = await _create_user(client, headers=headers, roles=["viewer", "operator"])

    assert response.status_code == 201
    payload = response.json()
    assert payload["email"] == "alice@example.com"
    assert payload["roles"] == ["operator", "viewer"]
    assert payload["id"]


async def test_create_user_normalizes_email(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    headers = await _admin_headers(client)

    response = await _create_user(client, headers=headers, email=" Alice@Example.COM ")

    assert response.status_code == 201
    assert response.json()["email"] == "alice@example.com"


async def test_create_user_rejects_duplicate_email(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    headers = await _admin_headers(client)
    await _create_user(client, headers=headers)

    response = await _create_user(client, headers=headers)

    assert response.status_code == 422
    assert "already exists" in response.json()["detail"]


async def test_create_user_rejects_short_password(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    headers = await _admin_headers(client)

    response = await _create_user(client, headers=headers, password="short")

    assert response.status_code == 422


async def test_login_returns_token_and_user(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.VIEWER])

    response = await _login(client)

    assert response.status_code == 200
    payload = response.json()
    assert payload["token_type"] == "bearer"
    assert payload["token"]
    assert payload["user"]["email"] == "alice@example.com"
    assert payload["user"]["roles"] == ["viewer"]


async def test_login_wrong_password_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app)

    response = await _login(client, password="wrong-password")

    assert response.status_code == 401


async def test_login_unknown_email_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _login(client, email="nobody@example.com")

    assert response.status_code == 401


async def test_oauth2_token_returns_access_token(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.VIEWER])

    response = await _oauth2_login(client)

    assert response.status_code == 200
    payload = response.json()
    assert payload["token_type"] == "bearer"
    assert payload["access_token"]


async def test_oauth2_token_wrong_password_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app)

    response = await _oauth2_login(client, password="wrong-password")

    assert response.status_code == 401


async def test_oauth2_token_unknown_email_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _oauth2_login(client, email="nobody@example.com")

    assert response.status_code == 401


async def test_oauth2_token_authorizes_current_user(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.VIEWER])
    token = (await _oauth2_login(client)).json()["access_token"]

    response = await client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    assert response.json()["email"] == "alice@example.com"


async def test_me_returns_current_user(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.VIEWER])
    token = await _login_token(client)

    response = await client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    assert response.json()["email"] == "alice@example.com"


async def test_me_without_token_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/auth/me")

    assert response.status_code == 401


async def test_me_with_garbage_token_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/auth/me", headers={"Authorization": "Bearer not.a.token"})

    assert response.status_code == 401


async def test_me_with_tampered_token_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app)
    token = await _login_token(client)
    mangled = token[:-2] + ("A" if token[-2] != "A" else "B") + token[-1]

    response = await client.get("/auth/me", headers={"Authorization": f"Bearer {mangled}"})

    assert response.status_code == 401


async def test_admin_can_list_users(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.ADMIN])
    token = await _login_token(client)

    response = await client.get("/auth/users", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    assert [user["email"] for user in response.json()] == ["alice@example.com"]


async def test_viewer_cannot_list_users(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _seed_user(app, roles=[Role.VIEWER])
    token = await _login_token(client)

    response = await client.get("/auth/users", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 403
