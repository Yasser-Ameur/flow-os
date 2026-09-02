"""Tests for the cron schedule CRUD endpoints.

``main.py`` does not mount the schedules router yet (that wiring belongs to
whoever owns ``create_app``), so these tests build their own app on top of
the same ``create_app`` the rest of the presentation suite uses, adding the
router and an in-memory schedule repository the way the eventual composition
root will.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.domain.identity import Role
from flowforge.domain.ids import NodeId, ScheduleId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.repositories import (
    InMemoryScheduleRepository,
    InMemoryWorkflowRepository,
)
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.api.schedules import router as schedules_router
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from fastapi import FastAPI

    from flowforge.application.auth import AuthService


@pytest.fixture
async def schedule_api() -> tuple[FastAPI, AsyncClient]:
    """An app with the schedules router mounted, and its own repository."""
    app = create_app(hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1))
    app.state.schedules = InMemoryScheduleRepository()
    app.include_router(schedules_router)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield app, client


@pytest.fixture
async def schedule_headers(schedule_api: tuple[FastAPI, AsyncClient]) -> dict[str, str]:
    app, _ = schedule_api
    auth: AuthService = app.state.auth
    user = await auth.create_user(
        email="admin@example.com", password="s3cret-password", roles=[Role.ADMIN]
    )
    return {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}


async def _create_workflow(app: FastAPI) -> WorkflowId:
    workflows: InMemoryWorkflowRepository = app.state.workflows
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[Node(id=NodeId("a"), node_type="a", name="start")],
        edges=[],
    )
    await workflows.save(workflow)
    return workflow.id


async def test_create_schedule_returns_201(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)

    response = await client.post(
        f"/workflows/{workflow_id}/schedules",
        json={"cron": "*/5 * * * *"},
        headers=schedule_headers,
    )

    assert response.status_code == 201
    body = response.json()
    assert body["workflow_id"] == str(workflow_id)
    assert body["cron"] == "*/5 * * * *"
    assert body["timezone"] == "UTC"
    assert body["enabled"] is True
    assert body["next_run_at"] is not None
    assert body["last_run_at"] is None
    assert body["last_error"] is None
    assert body["last_failure_at"] is None


async def test_create_schedule_rejects_unknown_workflow(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    _, client = schedule_api

    response = await client.post(
        f"/workflows/{uuid4()}/schedules",
        json={"cron": "*/5 * * * *"},
        headers=schedule_headers,
    )

    assert response.status_code == 404


async def test_create_schedule_rejects_invalid_cron(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)

    response = await client.post(
        f"/workflows/{workflow_id}/schedules",
        json={"cron": "not a cron"},
        headers=schedule_headers,
    )

    assert response.status_code == 422
    assert "invalid cron" in response.json()["detail"]


async def test_create_schedule_rejects_invalid_timezone(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)

    response = await client.post(
        f"/workflows/{workflow_id}/schedules",
        json={"cron": "* * * * *", "timezone": "Not/AZone"},
        headers=schedule_headers,
    )

    assert response.status_code == 422
    assert "invalid timezone" in response.json()["detail"]


async def test_list_schedules_returns_created(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)
    created = (
        await client.post(
            f"/workflows/{workflow_id}/schedules",
            json={"cron": "*/5 * * * *"},
            headers=schedule_headers,
        )
    ).json()

    response = await client.get(f"/workflows/{workflow_id}/schedules", headers=schedule_headers)

    assert response.status_code == 200
    assert [s["id"] for s in response.json()] == [created["id"]]


async def test_get_schedule_returns_full_definition(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)
    created = (
        await client.post(
            f"/workflows/{workflow_id}/schedules",
            json={"cron": "0 * * * *", "payload": {"x": 1}},
            headers=schedule_headers,
        )
    ).json()

    response = await client.get(f"/schedules/{created['id']}", headers=schedule_headers)

    assert response.status_code == 200
    assert response.json() == created


async def test_get_schedule_returns_404_when_missing(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    _, client = schedule_api

    response = await client.get(f"/schedules/{uuid4()}", headers=schedule_headers)

    assert response.status_code == 404


async def test_update_schedule_replaces_definition(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)
    created = (
        await client.post(
            f"/workflows/{workflow_id}/schedules",
            json={"cron": "*/5 * * * *"},
            headers=schedule_headers,
        )
    ).json()

    response = await client.put(
        f"/schedules/{created['id']}",
        json={"cron": "0 0 * * *", "enabled": False},
        headers=schedule_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert body["cron"] == "0 0 * * *"
    assert body["enabled"] is False
    assert body["next_run_at"] is None


async def test_update_schedule_returns_404_when_missing(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    _, client = schedule_api

    response = await client.put(
        f"/schedules/{uuid4()}",
        json={"cron": "* * * * *"},
        headers=schedule_headers,
    )

    assert response.status_code == 404


async def test_delete_schedule_returns_204_then_404(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    app, client = schedule_api
    workflow_id = await _create_workflow(app)
    created = (
        await client.post(
            f"/workflows/{workflow_id}/schedules",
            json={"cron": "*/5 * * * *"},
            headers=schedule_headers,
        )
    ).json()

    delete_response = await client.delete(f"/schedules/{created['id']}", headers=schedule_headers)
    assert delete_response.status_code == 204

    get_response = await client.get(f"/schedules/{created['id']}", headers=schedule_headers)
    assert get_response.status_code == 404


async def test_get_schedule_exposes_last_error_fields(
    schedule_api: tuple[FastAPI, AsyncClient], schedule_headers: dict[str, str]
) -> None:
    """A failure recorded by the dispatcher must be visible through the API."""
    app, client = schedule_api
    workflow_id = await _create_workflow(app)
    created = (
        await client.post(
            f"/workflows/{workflow_id}/schedules",
            json={"cron": "*/5 * * * *"},
            headers=schedule_headers,
        )
    ).json()

    repo: InMemoryScheduleRepository = app.state.schedules
    schedule = await repo.get(ScheduleId(UUID(created["id"])))
    failure_at = datetime(2026, 1, 1, tzinfo=UTC)
    await repo.save(
        replace(
            schedule, last_error="RuntimeError: queue is unreachable", last_failure_at=failure_at
        )
    )

    response = await client.get(f"/schedules/{created['id']}", headers=schedule_headers)

    assert response.status_code == 200
    body = response.json()
    assert body["last_error"] == "RuntimeError: queue is unreachable"
    assert datetime.fromisoformat(body["last_failure_at"]) == failure_at
