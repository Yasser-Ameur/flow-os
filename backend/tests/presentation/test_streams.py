"""Tests for the WebSocket execution stream endpoint."""

from __future__ import annotations

import asyncio
import queue as thread_queue
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from flowforge.application.events import (
    KIND_EXECUTION_PAUSED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_LOOP_ITERATION_COMPLETED,
    KIND_NODE_STARTED,
    KIND_NODE_SUCCEEDED,
    KIND_NODE_WAITING,
    KIND_ROUTE_EVALUATED,
    EventBus,
    ExecutionEvent,
)
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.persistence import SqlExecutionRepository
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.api.streams import (
    STREAM_QUEUE_SIZE,
    _bearer_token,
    _BoundedEventQueue,
    _event_json,
    _state_json,
)
from flowforge.presentation.main import _plugin_notification_event, create_app
from flowforge_contracts.capability import RuntimeKind

if TYPE_CHECKING:
    from pathlib import Path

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


def test_stream_terminal_snapshot_replays_node_route_and_loop_evidence_then_closes() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.SUCCEEDED)
    asyncio.run(app.state.executions.save(state))
    events = (
        ExecutionEvent(
            kind=KIND_NODE_SUCCEEDED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("condition"),
            output={"matched": True},
        ),
        ExecutionEvent(
            kind=KIND_ROUTE_EVALUATED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("condition"),
            edge_id=EdgeId("condition-to-body"),
            route_taken=True,
            reason="condition matched",
        ),
        ExecutionEvent(
            kind=KIND_LOOP_ITERATION_COMPLETED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("loop"),
            iteration=2,
            max_iterations=5,
        ),
        _event(state, KIND_EXECUTION_SUCCEEDED),
    )
    for event in events:
        asyncio.run(app.state.bus.publish(event))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        replay = [ws.receive_json() for _ in events]
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()

    assert snapshot["type"] == "snapshot"
    assert snapshot["state"]["status"] == "succeeded"
    assert [frame["event"]["kind"] for frame in replay] == [event.kind for event in events]
    assert replay[0]["event"]["output"] == {"matched": True}
    assert replay[1]["event"]["edge_id"] == "condition-to-body"
    assert replay[1]["event"]["route_taken"] is True
    assert replay[2]["event"]["iteration"] == 2
    assert replay[2]["event"]["max_iterations"] == 5
    assert closed.value.code == 1000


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


def test_stream_stays_open_across_a_pause_and_closes_on_the_eventual_terminal_status() -> None:
    """``paused`` is not terminal: a core.wait pause must not close the stream.

    A client watching a run that pauses keeps receiving frames -- node.waiting,
    execution.paused -- and the connection only closes once the resumed run
    reaches a real terminal status.
    """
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
        ws.receive_json()

        asyncio.run(bus.publish(_event(state, KIND_NODE_WAITING, node_id="wait")))
        waiting_frame = ws.receive_json()
        assert waiting_frame["event"]["kind"] == "node.waiting"

        asyncio.run(bus.publish(_event(state, KIND_EXECUTION_PAUSED)))
        paused_frame = ws.receive_json()
        assert paused_frame["event"]["kind"] == "execution.paused"

        # Still open: another live event is delivered rather than a disconnect.
        asyncio.run(bus.publish(_event(state, KIND_NODE_STARTED, node_id="after")))
        resumed_frame = ws.receive_json()
        assert resumed_frame["event"]["kind"] == "node.started"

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


def test_stream_replays_retained_events_after_snapshot() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)
    asyncio.run(app.state.executions.save(state))
    asyncio.run(app.state.bus.publish(_event(state, KIND_NODE_STARTED, node_id="earlier")))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        assert ws.receive_json()["type"] == "snapshot"
        replay = ws.receive_json()

    assert replay["type"] == "event"
    assert replay["event"]["node_id"] == "earlier"


def test_stream_reports_history_gap_before_bounded_replay() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)
    asyncio.run(app.state.executions.save(state))
    app.state.bus = EventBus(history_limit=2, history_store=app.state.executions)
    events = tuple(_event(state, KIND_NODE_STARTED, node_id=f"node-{index}") for index in range(3))
    for event in events:
        asyncio.run(app.state.bus.publish(event))
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        gap = ws.receive_json()
        replay = [ws.receive_json(), ws.receive_json()]

    assert snapshot["history"] == {"retained": 2, "dropped": 1}
    assert gap == {"type": "gap", "dropped": 1, "retained": 2}
    assert [frame["event"]["node_id"] for frame in replay] == ["node-1", "node-2"]


def test_terminal_evidence_replay_survives_api_restart(tmp_path: Path) -> None:
    database_file = tmp_path / "event-replay.db"
    engine = create_engine(f"sqlite+aiosqlite:///{database_file.as_posix()}")

    async def create_schema() -> None:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

    asyncio.run(create_schema())
    session_factory = create_session_factory(engine)
    first_repo = SqlExecutionRepository(session_factory)
    first_app = create_app(executions=first_repo)
    state = _state(status=ExecutionStatus.SUCCEEDED)
    events = (
        ExecutionEvent(
            kind=KIND_NODE_SUCCEEDED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("condition"),
            output={"matched": True},
        ),
        ExecutionEvent(
            kind=KIND_ROUTE_EVALUATED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("condition"),
            edge_id=EdgeId("selected-route"),
            route_taken=True,
        ),
        ExecutionEvent(
            kind=KIND_LOOP_ITERATION_COMPLETED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            node_id=NodeId("loop"),
            iteration=3,
            max_iterations=5,
        ),
        _event(state, KIND_EXECUTION_SUCCEEDED),
    )

    async def persist_first_process() -> None:
        await first_repo.save(state)
        for event in events:
            await first_app.state.bus.publish(event)

    asyncio.run(persist_first_process())

    # A fresh repository, EventBus, and FastAPI app model a complete API
    # restart while pointing at the same durable database.
    restarted_repo = SqlExecutionRepository(session_factory)
    restarted_app = create_app(executions=restarted_repo)
    token = _token(restarted_app, roles=[Role.ADMIN])
    with (
        TestClient(restarted_app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        replay = [ws.receive_json() for _ in events]
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()

    asyncio.run(engine.dispose())
    assert snapshot["history"] == {"retained": 4, "dropped": 0}
    assert [frame["event"]["kind"] for frame in replay] == [event.kind for event in events]
    assert replay[0]["event"]["node_id"] == "condition"
    assert replay[1]["event"]["edge_id"] == "selected-route"
    assert replay[2]["event"]["iteration"] == 3
    assert closed.value.code == 1000


def test_stream_subscribes_before_repository_snapshot() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)

    class PublishingRepository:
        async def get(self, execution_id: ExecutionId) -> ExecutionState:
            assert execution_id == state.execution_id
            await app.state.bus.publish(_event(state, KIND_NODE_STARTED, node_id="during-get"))
            return state

    app.state.executions = PublishingRepository()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        assert ws.receive_json()["type"] == "snapshot"
        frame = ws.receive_json()

    assert frame["event"]["node_id"] == "during-get"


def test_stream_queue_drops_oldest_and_reports_gap() -> None:
    state = _state(status=ExecutionStatus.RUNNING)
    queue = _BoundedEventQueue(maxsize=2)
    first = _event(state, KIND_NODE_STARTED, node_id="first")
    second = _event(state, KIND_NODE_STARTED, node_id="second")
    newest = _event(state, KIND_EXECUTION_SUCCEEDED)

    queue.put(first)
    queue.put(second)
    queue.put(newest)

    assert queue.take_dropped() == 1
    assert queue.get_nowait() is second
    assert queue.get_nowait() is newest


def test_event_json_redacts_and_handles_circular_output() -> None:
    state = _state(status=ExecutionStatus.RUNNING)
    output: dict[str, object] = {"password": "not-for-the-wire"}
    output["self"] = output
    payload = _event_json(
        ExecutionEvent(
            kind=KIND_NODE_STARTED,
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            output=output,
        )
    )

    assert payload["output"] == {"password": "[REDACTED]", "self": "[Circular]"}


def test_plugin_notification_requires_scope_and_redacts_before_history() -> None:
    execution_id = uuid4()
    workflow_id = uuid4()
    event = _plugin_notification_event(
        "progress",
        {
            "execution_id": str(execution_id),
            "workflow_id": str(workflow_id),
            "node_id": "search",
            "percent": 50,
            "api_key": "not-for-history",
        },
    )

    assert event is not None
    assert event.kind == "plugin.progress"
    assert event.execution_id == execution_id
    assert event.workflow_id == workflow_id
    assert event.output == {
        "execution_id": str(execution_id),
        "workflow_id": str(workflow_id),
        "node_id": "search",
        "percent": 50,
        "api_key": "[REDACTED]",
    }
    assert _plugin_notification_event("log", {"message": "global"}) is None


def test_bounded_event_queue_swallows_a_full_check_race() -> None:
    """A concurrent consumer can empty the queue between ``full()`` and
    ``get_nowait()``; the drop counter must not be bumped for a drop that
    never actually happened."""
    state = _state(status=ExecutionStatus.RUNNING)
    queue = _BoundedEventQueue(maxsize=1)

    class _RacyQueue:
        def full(self) -> bool:
            return True

        def get_nowait(self) -> None:
            raise thread_queue.Empty

        def put_nowait(self, item: object) -> None:
            pass

    queue._queue = _RacyQueue()  # type: ignore[assignment]
    queue.put(_event(state, KIND_NODE_STARTED, node_id="raced"))

    assert queue.take_dropped() == 0


def test_bearer_token_rejects_non_bearer_scheme() -> None:
    assert _bearer_token("Basic dXNlcjpwYXNz") is None


def test_bearer_token_rejects_missing_header() -> None:
    assert _bearer_token(None) is None


def test_state_json_includes_error_details() -> None:
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.FAILED,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        error=ExecutionError(kind=ErrorKind.RUNTIME, message="boom", attempt=2),
    )
    payload = _state_json(state)

    assert payload["error"] == {
        "kind": "runtime",
        "message": "boom",
        "node_id": None,
        "attempt": 2,
    }


def test_event_json_includes_error_details() -> None:
    state = _state(status=ExecutionStatus.RUNNING)
    event = ExecutionEvent(
        kind=KIND_NODE_STARTED,
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        node_id=NodeId("n"),
        error=ExecutionError(kind=ErrorKind.TIMEOUT, message="too slow", node_id=NodeId("n")),
    )
    payload = _event_json(event)

    assert payload["error"] == {
        "kind": "timeout",
        "message": "too slow",
        "node_id": "n",
        "attempt": None,
    }


def test_stream_dedupes_a_live_event_already_delivered_in_replay() -> None:
    """The documented rare overlap: an event both loaded into replay and
    delivered live gets discarded on its live delivery, keyed on ``event_id``."""
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)
    asyncio.run(app.state.executions.save(state))
    duplicate_event = _event(state, KIND_NODE_STARTED, node_id="dup")
    asyncio.run(app.state.bus.publish(duplicate_event))  # lands in replay

    class PublishingRepository:
        async def get(self, execution_id: ExecutionId) -> ExecutionState:
            await app.state.bus.publish(duplicate_event)  # redelivered live
            await app.state.bus.publish(_event(state, KIND_NODE_STARTED, node_id="fresh"))
            return state

    app.state.executions = PublishingRepository()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        assert snapshot["type"] == "snapshot"
        replay_frame = ws.receive_json()
        assert replay_frame["event"]["node_id"] == "dup"
        live_frame = ws.receive_json()
        assert live_frame["event"]["node_id"] == "fresh"


def test_stream_reports_drop_gap_during_live_relay() -> None:
    app = _app()
    state = _state(status=ExecutionStatus.RUNNING)

    class PublishingRepository:
        async def get(self, execution_id: ExecutionId) -> ExecutionState:
            for index in range(STREAM_QUEUE_SIZE + 3):
                await app.state.bus.publish(_event(state, KIND_NODE_STARTED, node_id=f"n{index}"))
            return state

    app.state.executions = PublishingRepository()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        assert snapshot["type"] == "snapshot"
        gap = ws.receive_json()
        assert gap == {"type": "gap", "dropped": 3}
        first_live = ws.receive_json()
        assert first_live["event"]["node_id"] == "n3"


def test_stream_flushes_live_queue_when_snapshot_is_already_terminal() -> None:
    """Events published while the repository snapshot is loading, after a
    terminal status has already been observed, are still flushed -- including
    reporting any drops from that live queue -- before the socket closes."""
    app = _app()
    state = _state(status=ExecutionStatus.SUCCEEDED)

    class PublishingRepository:
        async def get(self, execution_id: ExecutionId) -> ExecutionState:
            for index in range(STREAM_QUEUE_SIZE + 4):
                await app.state.bus.publish(_event(state, KIND_NODE_STARTED, node_id=f"n{index}"))
            return state

    app.state.executions = PublishingRepository()
    token = _token(app, roles=[Role.ADMIN])

    with (
        TestClient(app) as client,
        client.websocket_connect(
            f"/ws/executions/{state.execution_id}", headers=_auth_headers(token)
        ) as ws,
    ):
        snapshot = ws.receive_json()
        assert snapshot["type"] == "snapshot"
        gap = ws.receive_json()
        assert gap == {"type": "gap", "dropped": 4}
        first_live = ws.receive_json()
        assert first_live["event"]["node_id"] == "n4"


def test_create_app_wires_process_notifications_to_execution_history() -> None:
    app = _app()
    execution_id = ExecutionId(uuid4())
    workflow_id = WorkflowId(uuid4())
    process_host = app.state.plugin_host.host_for(RuntimeKind.PROCESS)

    asyncio.run(
        process_host._dispatch_notification(
            "status",
            {
                "execution_id": str(execution_id),
                "workflow_id": str(workflow_id),
                "status": "waiting",
            },
        )
    )

    history = app.state.bus.history(execution_id)
    assert len(history) == 1
    assert history[0].kind == "plugin.status"
    assert history[0].reason == "waiting"
