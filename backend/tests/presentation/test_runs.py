"""Tests for the manual run trigger endpoint."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from httpx import ASGITransport, AsyncClient

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fastapi import FastAPI

    from flowforge.application.auth import AuthService


class Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class StubRegistry:
    """Registry mapping node types to scripted behaviours."""

    def __init__(self, runners: Mapping[str, object]) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else Runner(behavior)
            for node_type, behavior in runners.items()
        }

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners


def _workflow() -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


async def _admin_headers(app: FastAPI) -> dict[str, str]:
    auth: AuthService = app.state.auth
    user = await auth.create_user(
        email="admin@example.com",
        password="s3cret-password",
        roles=[Role.ADMIN],
    )
    return {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}


async def test_trigger_queues_manual_run(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    workflow = _workflow()
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(
        f"/workflows/{workflow.id}/runs",
        json={"payload": {"x": 1}},
        headers=auth_headers,
    )

    assert response.status_code == 202
    payload = response.json()
    assert payload["workflow_id"] == str(workflow.id)
    assert payload["status"] == "queued"
    assert payload["job_id"]
    assert payload["execution_id"]


async def test_trigger_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(f"/workflows/{uuid4()}/runs", headers=auth_headers)

    assert response.status_code == 404


async def test_viewer_cannot_trigger_run(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    auth: AuthService = app.state.auth
    viewer = await auth.create_user(
        email="viewer@example.com",
        password="s3cret-password",
        roles=[Role.VIEWER],
    )
    headers = {"Authorization": f"Bearer {auth.issue_token(user_id=viewer.id)}"}

    response = await client.post(f"/workflows/{uuid4()}/runs", headers=headers)

    assert response.status_code == 403


async def test_trigger_end_to_end_records_execution() -> None:
    workflows = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()

    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=workflows,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    app = create_app(
        workflows=workflows,
        executions=executions,
        scheduler=scheduler,
        hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1),
    )
    workflow = _workflow()
    await workflows.save(workflow)
    headers = await _admin_headers(app)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(f"/workflows/{workflow.id}/runs", headers=headers)
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]
        await scheduler.run_one()

        (state,) = await executions.list()
        assert state.workflow_id == workflow.id
        assert str(state.execution_id) == execution_id
        assert state.status is ExecutionStatus.SUCCEEDED

        history = await client.get(f"/workflows/{workflow.id}/executions", headers=headers)
        assert history.status_code == 200
        assert history.json()[0]["status"] == "succeeded"
