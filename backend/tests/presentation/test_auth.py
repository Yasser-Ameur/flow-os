"""Tests for the authentication endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient


async def _create_user(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = "s3cret-password",
    roles: list[str] | None = None,
):
    body = {"email": email, "password": password}
    if roles:
        body["roles"] = roles
    return await client.post("/auth/users", json=body)


async def _login(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = "s3cret-password",
):
    return await client.post("/auth/login", json={"email": email, "password": password})


async def _oauth2_login(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = "s3cret-password",
):
    return await client.post("/auth/token", data={"username": email, "password": password})


async def _login_token(client: AsyncClient) -> str:
    return (await _login(client)).json()["token"]


async def test_create_user_returns_201_with_roles(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _create_user(client, roles=["viewer", "operator"])

    assert response.status_code == 201
    payload = response.json()
    assert payload["email"] == "alice@example.com"
    assert payload["roles"] == ["operator", "viewer"]
    assert payload["id"]


async def test_create_user_normalizes_email(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _create_user(client, email=" Alice@Example.COM ")

    assert response.status_code == 201
    assert response.json()["email"] == "alice@example.com"


async def test_create_user_rejects_duplicate_email(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client)

    response = await _create_user(client)

    assert response.status_code == 422
    assert "already exists" in response.json()["detail"]


async def test_create_user_rejects_short_password(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _create_user(client, password="short")

    assert response.status_code == 422


async def test_login_returns_token_and_user(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["viewer"])

    response = await _login(client)

    assert response.status_code == 200
    payload = response.json()
    assert payload["token_type"] == "bearer"
    assert payload["token"]
    assert payload["user"]["email"] == "alice@example.com"
    assert payload["user"]["roles"] == ["viewer"]


async def test_login_wrong_password_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client)

    response = await _login(client, password="wrong-password")

    assert response.status_code == 401


async def test_login_unknown_email_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _login(client, email="nobody@example.com")

    assert response.status_code == 401


async def test_oauth2_token_returns_access_token(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["viewer"])

    response = await _oauth2_login(client)

    assert response.status_code == 200
    payload = response.json()
    assert payload["token_type"] == "bearer"
    assert payload["access_token"]


async def test_oauth2_token_wrong_password_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client)

    response = await _oauth2_login(client, password="wrong-password")

    assert response.status_code == 401


async def test_oauth2_token_unknown_email_returns_401(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await _oauth2_login(client, email="nobody@example.com")

    assert response.status_code == 401


async def test_oauth2_token_authorizes_current_user(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["viewer"])
    token = (await _oauth2_login(client)).json()["access_token"]

    response = await client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    assert response.json()["email"] == "alice@example.com"


async def test_me_returns_current_user(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["viewer"])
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
    _, client = api
    await _create_user(client)
    token = await _login_token(client)
    mangled = token[:-2] + ("A" if token[-2] != "A" else "B") + token[-1]

    response = await client.get("/auth/me", headers={"Authorization": f"Bearer {mangled}"})

    assert response.status_code == 401


async def test_admin_can_list_users(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["admin"])
    token = await _login_token(client)

    response = await client.get("/auth/users", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 200
    assert [user["email"] for user in response.json()] == ["alice@example.com"]


async def test_viewer_cannot_list_users(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api
    await _create_user(client, roles=["viewer"])
    token = await _login_token(client)

    response = await client.get("/auth/users", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 403
