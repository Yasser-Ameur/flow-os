"""Tests for the background job worker running from the API lifespan.

These tests exercise the end-to-end vertical slice: a run is submitted over
HTTP, the lifespan worker executes it, live events are observed over the
WebSocket stream, and the finished execution is inspectable.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import Any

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


def _admin_token(app: FastAPI) -> str:
    auth: AuthService = app.state.auth
    user = asyncio.run(
        auth.create_user(
            email="admin@example.com",
            password="s3cret-password",
            roles=[Role.ADMIN],
        )
    )
    return auth.issue_token(user_id=user.id)


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _await_terminal(
    executions: InMemoryExecutionRepository,
    execution_id: ExecutionId,
    *,
    timeout_seconds: float = 5.0,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        state = asyncio.run(executions.get(execution_id))
        if state.status is ExecutionStatus.SUCCEEDED or state.status is ExecutionStatus.FAILED:
            return
        time.sleep(0.02)
    raise AssertionError(f"execution {execution_id} did not reach a terminal status")


def test_worker_lifecycle_processes_submitted_run() -> None:
    workflows = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()

    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    app = create_app(
        workflows=workflows,
        executions=executions,
        registry=StubRegistry({"a": noop}),
        start_worker=True,
        hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1),
    )
    workflow = _workflow()
    asyncio.run(workflows.save(workflow))
    headers = _headers(_admin_token(app))

    with TestClient(app) as client:
        response = client.post(
            f"/workflows/{workflow.id}/runs", json={"payload": {"x": 1}}, headers=headers
        )
        assert response.status_code == 202
        execution_id = ExecutionId(UUID(response.json()["execution_id"]))

        _await_terminal(executions, execution_id)

        history = client.get(f"/workflows/{workflow.id}/executions", headers=headers)
        assert history.status_code == 200
        assert history.json()[0]["status"] == "succeeded"


def test_stream_observes_live_worker_run() -> None:
    workflows = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    connected = threading.Event()
    holder: dict[str, Any] = {}

    async def gate(context: NodeContext) -> NodeResult:
        loop = asyncio.get_running_loop()
        release = asyncio.Event()
        holder["loop"] = loop
        holder["release"] = release
        connected.set()
        await release.wait()
        return NodeResult.success()

    app = create_app(
        workflows=workflows,
        executions=executions,
        registry=StubRegistry({"a": gate}),
        start_worker=True,
        hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1),
    )
    workflow = _workflow()
    asyncio.run(workflows.save(workflow))
    token = _admin_token(app)
    headers = _headers(token)
    ws_headers = {"authorization": f"Bearer {token}"}

    with TestClient(app) as client:
        response = client.post(f"/workflows/{workflow.id}/runs", headers=headers)
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        with client.websocket_connect(f"/ws/executions/{execution_id}", headers=ws_headers) as ws:
            snapshot = ws.receive_json()
            assert snapshot["type"] == "snapshot"
            assert snapshot["state"]["status"] in ("pending", "running")

            assert connected.wait(timeout=5)
            holder["loop"].call_soon_threadsafe(holder["release"].set)

            kinds: list[str] = []
            while True:
                try:
                    frame = ws.receive_json()
                except WebSocketDisconnect:
                    break
                assert frame["type"] in ("snapshot", "event")
                if frame["type"] == "event":
                    kinds.append(frame["event"]["kind"])
            assert "execution.succeeded" in kinds

    state = asyncio.run(executions.get(ExecutionId(UUID(execution_id))))
    assert state.status is ExecutionStatus.SUCCEEDED
