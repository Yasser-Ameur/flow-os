"""Tests for rate limiting on the login and webhook endpoints."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.presentation.api.auth import (
    LOGIN_RATE_LIMIT,
    LOGIN_RATE_WINDOW_SECONDS,
)
from flowforge.presentation.api.executions import (
    RESUME_TOKEN_HEADER,
    RESUME_TOKEN_RATE_LIMIT,
    RESUME_TOKEN_RATE_WINDOW_SECONDS,
)
from flowforge.presentation.api.webhooks import (
    WEBHOOK_RATE_LIMIT,
    WEBHOOK_RATE_WINDOW_SECONDS,
    WEBHOOK_SECRET_HEADER,
)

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


async def _login(
    client: AsyncClient,
    *,
    email: str = "alice@example.com",
    password: str = "s3cret-password",
) -> object:
    return await client.post("/auth/login", json={"email": email, "password": password})


def _webhook() -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
        webhook_secret="w3bh00k",
    )


async def test_login_accepted_up_to_limit(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)
    for _ in range(LOGIN_RATE_LIMIT):
        response = await _login(client)
        assert response.status_code == 200


async def test_login_throttled_past_limit(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)
    for _ in range(LOGIN_RATE_LIMIT):
        await _login(client)

    response = await _login(client)

    assert response.status_code == 429
    assert response.json()["detail"] == "rate limit exceeded"
    assert response.headers["retry-after"] == str(int(LOGIN_RATE_WINDOW_SECONDS))


async def test_login_throttle_counts_failures_too(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app)
    for _ in range(LOGIN_RATE_LIMIT):
        response = await _login(client, password="wrong-password")
        assert response.status_code == 401

    response = await _login(client, password="wrong-password")
    assert response.status_code == 429


async def test_rate_limited_login_denial_is_audited(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    await _create_user(app, roles=[Role.ADMIN])
    token = (await _login(client)).json()["token"]
    for _ in range(LOGIN_RATE_LIMIT - 1):
        await _login(client, password="wrong-password")

    response = await _login(client, password="wrong-password")
    assert response.status_code == 429

    audit = await client.get(
        "/audit",
        params={"action": "rate.limited"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert audit.status_code == 200
    assert any(entry["resource_id"] == "/auth/login" for entry in audit.json())


async def test_webhook_accepted_up_to_limit(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _webhook()
    await app.state.workflows.save(workflow)
    for _ in range(WEBHOOK_RATE_LIMIT):
        response = await client.post(
            f"/webhooks/{workflow.id}",
            headers={WEBHOOK_SECRET_HEADER: "w3bh00k"},
            json={},
        )
        assert response.status_code == 202


async def test_webhook_throttled_past_limit(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _webhook()
    await app.state.workflows.save(workflow)
    for _ in range(WEBHOOK_RATE_LIMIT):
        await client.post(
            f"/webhooks/{workflow.id}",
            headers={WEBHOOK_SECRET_HEADER: "w3bh00k"},
            json={},
        )

    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={WEBHOOK_SECRET_HEADER: "w3bh00k"},
        json={},
    )

    assert response.status_code == 429
    assert response.json()["detail"] == "rate limit exceeded"
    assert response.headers["retry-after"] == str(int(WEBHOOK_RATE_WINDOW_SECONDS))


def _paused_state() -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        resume_token="tok-rate-limit",
    )


async def test_unauthenticated_resume_accepted_up_to_limit(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    for _ in range(RESUME_TOKEN_RATE_LIMIT):
        state = _paused_state()
        await app.state.executions.save(state)
        response = await client.post(
            f"/executions/{state.execution_id}/resume",
            headers={RESUME_TOKEN_HEADER: "tok-rate-limit"},
        )
        assert response.status_code == 202


async def test_unauthenticated_resume_throttled_past_limit(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    for _ in range(RESUME_TOKEN_RATE_LIMIT):
        state = _paused_state()
        await app.state.executions.save(state)
        await client.post(
            f"/executions/{state.execution_id}/resume",
            headers={RESUME_TOKEN_HEADER: "tok-rate-limit"},
        )

    extra = _paused_state()
    await app.state.executions.save(extra)
    response = await client.post(
        f"/executions/{extra.execution_id}/resume",
        headers={RESUME_TOKEN_HEADER: "tok-rate-limit"},
    )

    assert response.status_code == 429
    assert response.json()["detail"] == "rate limit exceeded"
    assert response.headers["retry-after"] == str(int(RESUME_TOKEN_RATE_WINDOW_SECONDS))


async def test_authenticated_resume_is_not_rate_limited_by_the_token_budget(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A JWT-authenticated resume never touches the unauthenticated budget."""
    app, client = api
    for _ in range(RESUME_TOKEN_RATE_LIMIT + 2):
        state = _paused_state()
        await app.state.executions.save(state)
        response = await client.post(
            f"/executions/{state.execution_id}/resume", headers=auth_headers
        )
        assert response.status_code == 202
