"""Tests for the WebSocket execution stream endpoint."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from flowforge.application.events import (
    KIND_EXECUTION_SUCCEEDED,
    KIND_NODE_STARTED,
    ExecutionEvent,
)
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from fastapi import FastAPI

    from flowforge.application.auth import AuthService


def _app() -> FastAPI:
    return create_app(hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1))


def _state(*, status: ExecutionStatus = ExecutionStatus.SUCCEEDED) -> ExecutionState:
    finished_at = None
    if status in (ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED):
        finished_at = datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=status,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        finished_at=finished_at,
    )


def _event(state: ExecutionState, kind: str, *, node_id: str | None = None) -> ExecutionEvent:
    return ExecutionEvent(
        kind=kind,
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        node_id=NodeId(node_id) if node_id else None,
    )


def _token(app: FastAPI, *, roles: list[Role] | None = None) -> str:
    auth: AuthService = app.state.auth
    user = asyncio.run(
        auth.create_user(
            email="streamer@example.com",
            password="s3cret-password",
            roles=roles or [],
        )
    )
    return auth.issue_token(user_id=user.id)


def _auth_headers(token: str) -> dict[str, str]:
    return {"authorization": f"Bearer {token}"}


def test_stream_sends_snapshot_on_connect() -> None:
    app = _app()
    state = _state()
    asyncio.run(app.state.executions.save(state))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        frame = ws.receive_json()

    assert frame["type"] == "snapshot"
    payload = frame["state"]
    assert payload["execution_id"] == str(state.execution_id)
    assert payload["workflow_id"] == str(state.workflow_id)
    assert payload["status"] == "succeeded"
    assert payload["finished_at"] is not None


def test_stream_terminal_snapshot_closes_immediately() -> None:
    app = _app()
    state = _state()
    asyncio.run(app.state.executions.save(state))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        frame = ws.receive_json()
        assert frame["type"] == "snapshot"
        assert frame["state"]["status"] == "succeeded"
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_unknown_execution_closes() -> None:
    app = _app()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{uuid4()}", headers=_auth_headers(token)) as ws,
    ):
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "execution not found"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_invalid_id_closes() -> None:
    app = _app()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect("/ws/executions/not-a-uuid", headers=_auth_headers(token)) as ws,
    ):
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "invalid execution id"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_relays_live_events_and_closes_on_terminal() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)
    asyncio.run(app.state.executions.save(state))
    bus = app.state.bus
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        assert snapshot["type"] == "snapshot"

        asyncio.run(bus.publish(_event(state, KIND_NODE_STARTED, node_id="a")))
        node_frame = ws.receive_json()
        assert node_frame["type"] == "event"
        assert node_frame["event"]["kind"] == "node.started"
        assert node_frame["event"]["node_id"] == "a"

        asyncio.run(bus.publish(_event(state, KIND_EXECUTION_SUCCEEDED)))
        terminal_frame = ws.receive_json()
        assert terminal_frame["event"]["kind"] == "execution.succeeded"

        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_ignores_other_executions() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)
    other = _state()
    asyncio.run(app.state.executions.save(state))
    bus = app.state.bus
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        ws.receive_json()

        asyncio.run(bus.publish(_event(other, KIND_NODE_STARTED, node_id="x")))
        asyncio.run(bus.publish(_event(state, KIND_EXECUTION_SUCCEEDED)))

        frame = ws.receive_json()
        assert frame["type"] == "event"
        assert frame["event"]["kind"] == "execution.succeeded"

        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_requires_authentication() -> None:
    app = _app()

    with TestClient(app) as client, client.websocket_connect(f"/ws/executions/{uuid4()}") as ws:
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "missing bearer token"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_accepts_token_query_parameter() -> None:
    app = _app()
    state = _state()
    asyncio.run(app.state.executions.save(state))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{state.execution_id}?token={token}") as ws,
    ):
        frame = ws.receive_json()

    assert frame["type"] == "snapshot"
    assert frame["state"]["execution_id"] == str(state.execution_id)


def test_stream_rejects_invalid_token_query_parameter() -> None:
    app = _app()

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{uuid4()}?token=not.a.token") as ws,
    ):
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "invalid or expired token"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_rejects_invalid_token() -> None:
    app = _app()

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{uuid4()}", headers={"authorization": "Bearer not.a.token"}
        ) as ws,
    ):
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "invalid or expired token"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_denied_without_execution_read() -> None:
    app = _app()
    token = _token(app)

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{uuid4()}", headers=_auth_headers(token)) as ws,
    ):
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "missing permission: execution.read"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()
