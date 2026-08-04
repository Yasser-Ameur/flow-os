"""Tests for the public webhook trigger endpoint."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from httpx import ASGITransport, AsyncClient

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)
from flowforge.presentation.api.webhooks import (
    LEGACY_WEBHOOK_SECRET_HEADER,
    WEBHOOK_SECRET_HEADER,
)
from flowforge.presentation.main import create_app
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fastapi import FastAPI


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


def _workflow(*, webhook_secret: str | None = None) -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
        webhook_secret=webhook_secret,
    )


async def _app_with(
    workflows: InMemoryWorkflowRepository,
    executions: InMemoryExecutionRepository,
) -> tuple[FastAPI, AsyncClient]:
    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=workflows,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    app = create_app(workflows=workflows, executions=executions, scheduler=scheduler)
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://test")
    return app, client


async def test_webhook_queues_run_with_secret(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _workflow(webhook_secret="w3bh00k")
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={WEBHOOK_SECRET_HEADER: "w3bh00k"},
        json={"event": "deploy"},
    )

    assert response.status_code == 202
    payload = response.json()
    assert payload["workflow_id"] == str(workflow.id)
    assert payload["status"] == "queued"
    assert payload["job_id"]
    assert payload["execution_id"]


async def test_webhook_rejects_wrong_secret(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _workflow(webhook_secret="w3bh00k")
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={WEBHOOK_SECRET_HEADER: "wrong"},
        json={},
    )

    assert response.status_code == 401


async def test_webhook_accepts_legacy_header(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _workflow(webhook_secret="w3bh00k")
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={LEGACY_WEBHOOK_SECRET_HEADER: "w3bh00k"},
        json={},
    )

    assert response.status_code == 202


async def test_webhook_missing_secret_header_rejected(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    workflow = _workflow(webhook_secret="w3bh00k")
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(f"/webhooks/{workflow.id}", json={})

    assert response.status_code == 401


async def test_webhook_unknown_workflow_returns_404(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.post(
        f"/webhooks/{uuid4()}",
        headers={WEBHOOK_SECRET_HEADER: "anything"},
    )

    assert response.status_code == 404


async def test_webhook_without_secret_configured_returns_404(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    workflow = _workflow(webhook_secret=None)
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(workflow)

    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={WEBHOOK_SECRET_HEADER: "anything"},
    )

    assert response.status_code == 404


async def test_webhook_end_to_end_records_execution_and_audit() -> None:
    workflows = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow(webhook_secret="w3bh00k")
    await workflows.save(workflow)

    app, client = await _app_with(workflows, executions)
    response = await client.post(
        f"/webhooks/{workflow.id}",
        headers={WEBHOOK_SECRET_HEADER: "w3bh00k"},
        json={"event": "deploy"},
    )
    assert response.status_code == 202
    execution_id = response.json()["execution_id"]

    scheduler: Scheduler = app.state.scheduler
    await scheduler.run_one()

    (state,) = await executions.list()
    assert str(state.execution_id) == execution_id
    assert state.status is ExecutionStatus.SUCCEEDED

    audit = await client.get(
        "/audit",
        params={"action": "webhook.trigger"},
        headers={"Authorization": f"Bearer {await _admin_token(client)}"},
    )
    entries = audit.json()
    assert any(
        entry["resource_id"] == str(workflow.id) and entry["outcome"] == "success"
        for entry in entries
    )


async def _admin_token(client: AsyncClient) -> str:
    await client.post(
        "/auth/users",
        json={"email": "admin@example.com", "password": "s3cret-password", "roles": ["admin"]},
    )
    login = await client.post(
        "/auth/login",
        json={"email": "admin@example.com", "password": "s3cret-password"},
    )
    return login.json()["token"]
