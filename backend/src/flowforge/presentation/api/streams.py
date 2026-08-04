"""WebSocket streaming of live execution events.

Connecting to ``/ws/executions/{execution_id}`` first receives a ``snapshot``
frame with the current execution state, then a stream of ``event`` frames as
the engine publishes node and execution lifecycle events. The server closes
the connection after the execution reaches a terminal state.

Events are relayed through a thread-safe queue: the endpoint polls it with a
short sleep so it stays loop-safe and never leaks executor threads, and
subscriptions are always torn down when the client disconnects.
"""

from __future__ import annotations

import asyncio
import queue as thread_queue
from typing import TYPE_CHECKING
from uuid import UUID

from fastapi import APIRouter, WebSocket

from flowforge.application.auth import AuthenticationError
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_SUCCEEDED,
    EventBus,
    ExecutionEvent,
)
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.identity import Permission
from flowforge.domain.ids import ExecutionId

if TYPE_CHECKING:
    from flowforge.application.ports import ExecutionRepository
    from flowforge.domain.execution import ExecutionState

router = APIRouter(prefix="/ws", tags=["streams"])

TERMINAL_EVENT_KINDS = frozenset(
    {KIND_EXECUTION_CANCELLED, KIND_EXECUTION_FAILED, KIND_EXECUTION_SUCCEEDED}
)

TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)


@router.websocket("/executions/{execution_id}")
async def stream_execution(websocket: WebSocket, execution_id: str) -> None:
    """Stream ``snapshot`` then live ``event`` frames for an execution.

    The endpoint authenticates the bearer token directly from the websocket
    headers and requires the ``execution.read`` permission. Services are
    resolved from the application state on the websocket (the shared event bus,
    execution repository, and auth service) instead of FastAPI dependencies,
    which do not support ``Request``-based providers on WebSocket routes.
    """
    executions: ExecutionRepository = websocket.app.state.executions
    bus: EventBus = websocket.app.state.bus
    await websocket.accept()
    if not await _authorize(websocket):
        await websocket.close(code=1008)
        return
    try:
        parsed = ExecutionId(UUID(execution_id))
    except ValueError:
        await websocket.send_json({"type": "error", "message": "invalid execution id"})
        await websocket.close(code=1008)
        return
    try:
        state = await executions.get(parsed)
    except KeyError:
        await websocket.send_json({"type": "error", "message": "execution not found"})
        await websocket.close(code=1008)
        return

    incoming: thread_queue.Queue[ExecutionEvent] = thread_queue.Queue()

    async def forward(event: ExecutionEvent) -> None:
        if event.execution_id == parsed:
            incoming.put(event)

    bus.subscribe(forward)
    try:
        await websocket.send_json({"type": "snapshot", "state": _state_json(state)})
        if state.status in TERMINAL_EXECUTION_STATUSES:
            await websocket.close(code=1000)
            return
        while True:
            if not incoming.empty():
                event = incoming.get_nowait()
                await websocket.send_json({"type": "event", "event": _event_json(event)})
                if event.kind in TERMINAL_EVENT_KINDS:
                    await websocket.close(code=1000)
                    return
            await asyncio.sleep(0.02)
    finally:
        bus.unsubscribe(forward)


def _bearer_token(authorization: str | None) -> str | None:
    """Return the token from an ``Authorization: Bearer`` header, if present."""
    if authorization is None:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token


async def _authorize(websocket: WebSocket) -> bool:
    """Authenticate the websocket and require ``execution.read``.

    The token is read from the ``Authorization: Bearer`` header first, then
    from the ``token`` query parameter. Browsers cannot attach request headers
    to a WebSocket, so the query parameter is the standard way for a web
    frontend to authenticate the stream.

    Sends an error frame before returning ``False`` so callers can close with
    code ``1008`` (policy violation) after the connection is accepted.
    """
    token = _bearer_token(websocket.headers.get("authorization")) or websocket.query_params.get(
        "token"
    )
    if token is None:
        await websocket.send_json({"type": "error", "message": "missing bearer token"})
        return False
    try:
        user = await websocket.app.state.auth.user_from_token(token)
    except AuthenticationError:
        await websocket.send_json({"type": "error", "message": "invalid or expired token"})
        return False
    if not user.has_permission(Permission.EXECUTION_READ):
        await websocket.send_json(
            {"type": "error", "message": f"missing permission: {Permission.EXECUTION_READ.value}"}
        )
        return False
    return True


def _state_json(state: ExecutionState) -> dict[str, object]:
    error = None
    if state.error is not None:
        error = {
            "kind": state.error.kind.value,
            "message": state.error.message,
            "node_id": state.error.node_id,
            "attempt": state.error.attempt,
        }
    return {
        "execution_id": str(state.execution_id),
        "workflow_id": str(state.workflow_id),
        "status": state.status.value,
        "started_at": state.started_at.isoformat(),
        "finished_at": state.finished_at.isoformat() if state.finished_at is not None else None,
        "error": error,
    }


def _event_json(event: ExecutionEvent) -> dict[str, object]:
    error = None
    if event.error is not None:
        error = {
            "kind": event.error.kind.value,
            "message": event.error.message,
            "node_id": event.error.node_id,
            "attempt": event.error.attempt,
        }
    return {
        "kind": event.kind,
        "execution_id": str(event.execution_id),
        "workflow_id": str(event.workflow_id),
        "timestamp": event.timestamp.isoformat(),
        "node_id": event.node_id,
        "attempt": event.attempt,
        "error": error,
        "output": event.output,
    }
