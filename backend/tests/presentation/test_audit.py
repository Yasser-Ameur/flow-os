"""Tests for the audit log endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flowforge.domain.audit import AuditAction
from flowforge.domain.identity import Role

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient

    from flowforge.application.audit import AuditService

AUDITOR = "viewer"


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


async def _get_audit(
    client: AsyncClient,
    token: str,
    *,
    params: dict[str, object] | None = None,
) -> object:
    return await client.get(
        "/audit",
        params=params or {},
        headers={"Authorization": f"Bearer {token}"},
    )


async def test_audit_requires_permission(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)  # default role: viewer (no audit.read)
    token = await _token(client)

    response = await _get_audit(client, token)

    assert response.status_code == 403
    assert "audit.read" in response.json()["detail"]


async def test_audit_requires_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/audit")

    assert response.status_code == 401


async def test_admin_lists_audit_entries(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.ADMIN])
    token = await _token(client)
    audit: AuditService = app.state.audit
    actor = await audit.record(
        action=AuditAction.WORKFLOW_CREATE,
        resource_type="workflow",
        detail={"version": 1},
    )

    response = await _get_audit(client, token)

    assert response.status_code == 200
    payload = response.json()
    assert len(payload) >= 1
    first = payload[0]
    assert first["action"] == "workflow.create"
    assert first["resource_type"] == "workflow"
    assert first["outcome"] == "success"
    assert first["detail"] == {"version": 1}
    assert str(actor.audit_id) in [entry["audit_id"] for entry in payload]


async def test_audit_filters_by_action(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.ADMIN])
    token = await _token(client)
    audit: AuditService = app.state.audit
    await audit.record(action=AuditAction.WORKFLOW_DELETE, resource_type="workflow")
    await audit.record(action=AuditAction.RUN_TRIGGER, resource_type="workflow")

    response = await _get_audit(client, token, params={"action": "workflow.delete"})

    assert response.status_code == 200
    payload = response.json()
    assert payload
    assert all(entry["action"] == "workflow.delete" for entry in payload)


async def test_audit_filters_by_resource_type(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.ADMIN])
    token = await _token(client)
    audit: AuditService = app.state.audit
    await audit.record(action=AuditAction.WORKFLOW_CREATE, resource_type="workflow")
    await audit.record(action=AuditAction.LOGIN, resource_type="auth")

    response = await _get_audit(client, token, params={"resource_type": "auth"})

    assert response.status_code == 200
    payload = response.json()
    assert payload
    assert all(entry["resource_type"] == "auth" for entry in payload)


async def test_login_records_success_and_failure(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.ADMIN])
    await client.post(
        "/auth/login",
        json={"email": "alice@example.com", "password": "wrong-password"},
    )
    token = await _token(client)

    response = await _get_audit(client, token, params={"action": "auth.login"})

    assert response.status_code == 200
    payload = response.json()
    assert any(entry["outcome"] == "failure" for entry in payload)
    assert any(entry["outcome"] == "success" for entry in payload)


async def test_denied_request_is_recorded(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)  # viewer cannot manage users
    viewer_token = await _token(client)
    await _create_user(app, email="bob@example.com", roles=[Role.ADMIN])
    admin_token = await _token(client, email="bob@example.com")

    denied = await client.get("/auth/users", headers={"Authorization": f"Bearer {viewer_token}"})
    assert denied.status_code == 403

    response = await _get_audit(client, admin_token, params={"action": "access.denied"})

    assert response.status_code == 200
    payload = response.json()
    assert any(entry["resource_id"] == "user.manage" for entry in payload)
