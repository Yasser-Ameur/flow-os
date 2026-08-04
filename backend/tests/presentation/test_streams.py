"""Tests for the WebSocket execution stream endpoint."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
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
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.presentation.main import create_app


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


def test_stream_sends_snapshot_on_connect() -> None:
    app = create_app()
    state = _state()
    asyncio.run(app.state.executions.save(state))

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{state.execution_id}") as ws,
    ):
        frame = ws.receive_json()

    assert frame["type"] == "snapshot"
    payload = frame["state"]
    assert payload["execution_id"] == str(state.execution_id)
    assert payload["workflow_id"] == str(state.workflow_id)
    assert payload["status"] == "succeeded"
    assert payload["finished_at"] is not None


def test_stream_terminal_snapshot_closes_immediately() -> None:
    app = create_app()
    state = _state()
    asyncio.run(app.state.executions.save(state))

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{state.execution_id}") as ws,
    ):
        frame = ws.receive_json()
        assert frame["type"] == "snapshot"
        assert frame["state"]["status"] == "succeeded"
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_unknown_execution_closes() -> None:
    app = create_app()

    with TestClient(app) as client, client.websocket_connect(f"/ws/executions/{uuid4()}") as ws:
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "execution not found"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_invalid_id_closes() -> None:
    app = create_app()

    with TestClient(app) as client, client.websocket_connect("/ws/executions/not-a-uuid") as ws:
        frame = ws.receive_json()
        assert frame == {"type": "error", "message": "invalid execution id"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_stream_relays_live_events_and_closes_on_terminal() -> None:
    app = create_app()
    state = _state(status=ExecutionStatus.RUNNING)
    asyncio.run(app.state.executions.save(state))
    bus = app.state.bus

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{state.execution_id}") as ws,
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
    app = create_app()
    state = _state(status=ExecutionStatus.RUNNING)
    other = _state()
    asyncio.run(app.state.executions.save(state))
    bus = app.state.bus

    with (
        TestClient(app) as client,
        client.websocket_connect(f"/ws/executions/{state.execution_id}") as ws,
    ):
        ws.receive_json()

        asyncio.run(bus.publish(_event(other, KIND_NODE_STARTED, node_id="x")))
        asyncio.run(bus.publish(_event(state, KIND_EXECUTION_SUCCEEDED)))

        frame = ws.receive_json()
        assert frame["type"] == "event"
        assert frame["event"]["kind"] == "execution.succeeded"

        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()
