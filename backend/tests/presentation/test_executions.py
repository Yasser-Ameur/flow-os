"""Tests for the execution history endpoints."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient

    from flowforge.infrastructure.repositories import (
        InMemoryExecutionRepository,
        InMemoryWorkflowRepository,
    )


def _workflow(*, workflow_id: WorkflowId | None = None) -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=workflow_id or WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


def _state(
    *,
    workflow_id: WorkflowId | None = None,
    status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    error: ExecutionError | None = None,
    workflow_version: int | None = None,
    workflow_snapshot: dict[str, object] | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=datetime.now(UTC),
        finished_at=datetime.now(UTC),
        error=error,
        workflow_version=workflow_version,
        workflow_snapshot=workflow_snapshot or {},
    )


async def test_list_executions_is_empty_by_default(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get("/executions", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == []


async def test_list_executions_returns_saved_snapshots(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state()
    await executions.save(state)

    response = await client.get("/executions", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert len(payload) == 1
    assert payload[0]["execution_id"] == str(state.execution_id)
    assert payload[0]["workflow_id"] == str(state.workflow_id)
    assert payload[0]["status"] == "succeeded"


async def test_list_executions_filters_by_workflow(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    workflow_id = WorkflowId(uuid4())
    await executions.save(_state(workflow_id=workflow_id))
    await executions.save(_state())

    response = await client.get(f"/executions?workflow_id={workflow_id}", headers=auth_headers)

    assert response.status_code == 200
    assert [item["workflow_id"] for item in response.json()] == [str(workflow_id)]


async def test_get_execution_returns_snapshot(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(
        status=ExecutionStatus.FAILED,
        error=ExecutionError(kind=ErrorKind.RUNTIME, message="boom"),
        workflow_version=9,
        workflow_snapshot={"name": "historical", "nodes": [{"id": "a"}]},
    )
    await executions.save(state)

    response = await client.get(f"/executions/{state.execution_id}", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert payload["execution_id"] == str(state.execution_id)
    assert payload["status"] == "failed"
    assert payload["workflow_version"] == 9
    assert payload["workflow_snapshot"]["name"] == "historical"
    assert payload["error"]["kind"] == "runtime"
    assert payload["error"]["message"] == "boom"


async def test_get_unknown_execution_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get(f"/executions/{uuid4()}", headers=auth_headers)

    assert response.status_code == 404


async def test_cancel_execution_routes_request_to_scheduler(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PENDING)
    await executions.save(state)

    class RecordingScheduler:
        def __init__(self) -> None:
            self.cancelled: list[ExecutionId] = []

        async def cancel(self, execution_id: ExecutionId) -> bool:
            self.cancelled.append(execution_id)
            return True

    scheduler = RecordingScheduler()
    app.state.scheduler = scheduler

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    assert scheduler.cancelled == [state.execution_id]


async def test_cancel_execution_rejects_non_running_or_terminal_state(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    pending = _state(status=ExecutionStatus.PENDING)
    finished = _state(status=ExecutionStatus.SUCCEEDED)
    await executions.save(pending)
    await executions.save(finished)

    pending_response = await client.post(
        f"/executions/{pending.execution_id}/cancel", headers=auth_headers
    )
    finished_response = await client.post(
        f"/executions/{finished.execution_id}/cancel", headers=auth_headers
    )

    assert pending_response.status_code == 409
    assert finished_response.status_code == 409


async def test_cancel_execution_reports_a_worker_that_cannot_act(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A refusal from the scheduler is a 409, not a silent 202.

    The worker that received the request may not hold the job's claim -- a run
    outliving its visibility window is taken over -- and it says so. Answering
    202 there would tell the caller an execution was cancelled while the worker
    that owns it carries on.
    """
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.RUNNING)
    await executions.save(state)

    class RefusingScheduler:
        async def cancel(self, execution_id: ExecutionId) -> bool:
            return False

    app.state.scheduler = RefusingScheduler()

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 409
    assert "worker" in response.json()["detail"]


async def test_workflow_executions_lists_history(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    workflow_id = WorkflowId(uuid4())
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(_workflow(workflow_id=workflow_id))
    executions: InMemoryExecutionRepository = app.state.executions
    await executions.save(_state(workflow_id=workflow_id))

    response = await client.get(f"/workflows/{workflow_id}/executions", headers=auth_headers)

    assert response.status_code == 200
    assert len(response.json()) == 1


async def test_workflow_executions_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get(f"/workflows/{uuid4()}/executions", headers=auth_headers)

    assert response.status_code == 404


async def test_executions_require_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/executions")

    assert response.status_code == 401


async def test_executions_denied_without_any_role(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    auth = app.state.auth
    user = await auth.create_user(email="nobody@example.com", password="s3cret-password")
    headers = {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}

    response = await client.get("/executions", headers=headers)

    assert response.status_code == 403
