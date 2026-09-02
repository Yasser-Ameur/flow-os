"""WebSocket streaming of live execution events.

Connecting to ``/ws/executions/{execution_id}`` first receives a ``snapshot``
frame with the current execution state, then a stream of ``event`` frames as
the engine publishes node and execution lifecycle events. The server closes
the connection after the execution reaches a terminal state.

``paused`` is deliberately not terminal here, the same as in the domain's own
transition table: a node suspended by ``core.wait`` is waiting on a decision,
not finished. The connection stays open across a pause, delivering
``node.waiting`` and ``execution.paused`` like any other event, and closes
only once the resumed run reaches a real terminal status (or the client
disconnects). A client that wants to react to a pause watches for
``execution.paused`` rather than for the stream closing.

Events are relayed through a thread-safe queue: the endpoint polls it with a
short sleep so it stays loop-safe and never leaks executor threads, and
subscriptions are always torn down when the client disconnects.
"""

from __future__ import annotations

import asyncio
import queue as thread_queue
from threading import Lock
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
    safe_debug_value,
)
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.identity import Permission
from flowforge.domain.ids import ExecutionId

if TYPE_CHECKING:
    from flowforge.application.ports import ExecutionRepository
    from flowforge.domain.execution import ExecutionState

router = APIRouter(prefix="/ws", tags=["streams"])

STREAM_QUEUE_SIZE = 256

TERMINAL_EVENT_KINDS = frozenset(
    {KIND_EXECUTION_CANCELLED, KIND_EXECUTION_FAILED, KIND_EXECUTION_SUCCEEDED}
)

TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)


class _BoundedEventQueue:
    """Thread-safe latest-event queue with an explicit drop-oldest policy."""

    def __init__(self, maxsize: int = STREAM_QUEUE_SIZE) -> None:
        self._queue: thread_queue.Queue[ExecutionEvent] = thread_queue.Queue(maxsize=maxsize)
        self._dropped = 0
        self._lock = Lock()

    def put(self, event: ExecutionEvent) -> None:
        """Enqueue ``event``, dropping the oldest item when the queue is full.

        Keeping the newest item means a terminal event is not stranded behind
        an unbounded backlog from a slow websocket client.
        """
        with self._lock:
            if self._queue.full():
                try:
                    self._queue.get_nowait()
                except thread_queue.Empty:
                    pass
                else:
                    self._dropped += 1
            self._queue.put_nowait(event)

    def get_nowait(self) -> ExecutionEvent:
        return self._queue.get_nowait()

    def take_dropped(self) -> int:
        """Return and reset the number of events dropped since the last call."""
        with self._lock:
            dropped = self._dropped
            self._dropped = 0
            return dropped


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
    incoming = _BoundedEventQueue()

    async def forward(event: ExecutionEvent) -> None:
        incoming.put(event)

    # Registration and history capture are atomic. Taking the repository
    # snapshot afterwards closes the old get-then-subscribe race where an
    # event could be absent from both the state snapshot and the live queue.
    replay = await bus.subscribe_with_replay(parsed, forward)
    try:
        try:
            state = await executions.get(parsed)
        except KeyError:
            await websocket.send_json({"type": "error", "message": "execution not found"})
            await websocket.close(code=1008)
            return
        await websocket.send_json(
            {
                "type": "snapshot",
                "state": _state_json(state),
                "history": {"retained": replay.retained, "dropped": replay.dropped},
            }
        )
        if replay.dropped:
            await websocket.send_json(
                {"type": "gap", "dropped": replay.dropped, "retained": replay.retained}
            )
        terminal_seen = state.status in TERMINAL_EXECUTION_STATUSES
        replayed_ids = {event.event_id for event in replay.events}
        for event in replay.events:
            await websocket.send_json({"type": "event", "event": _event_json(event)})
            if event.kind in TERMINAL_EVENT_KINDS:
                terminal_seen = True
        pending_live_drops = 0
        if terminal_seen:
            # Events published after the atomic replay boundary but while the
            # repository snapshot was loading live in ``incoming``. Flush the
            # bounded queue once so a terminal snapshot cannot reopen the race
            # by closing before those events are delivered.
            while True:
                try:
                    event = incoming.get_nowait()
                except thread_queue.Empty:
                    break
                pending_live_drops += incoming.take_dropped()
                if event.event_id in replayed_ids:
                    continue
                if pending_live_drops:
                    await websocket.send_json({"type": "gap", "dropped": pending_live_drops})
                    pending_live_drops = 0
                await websocket.send_json({"type": "event", "event": _event_json(event)})
            await websocket.close(code=1000)
            return
        while True:
            try:
                event = incoming.get_nowait()
            except thread_queue.Empty:
                await asyncio.sleep(0.02)
                continue
            pending_live_drops += incoming.take_dropped()
            if event.event_id in replayed_ids:
                replayed_ids.remove(event.event_id)
                continue
            if pending_live_drops:
                await websocket.send_json({"type": "gap", "dropped": pending_live_drops})
                pending_live_drops = 0
            await websocket.send_json({"type": "event", "event": _event_json(event)})
            if event.kind in TERMINAL_EVENT_KINDS:
                await websocket.close(code=1000)
                return
    finally:
        bus.unsubscribe_execution(parsed, forward)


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
            "message": safe_debug_value(state.error.message),
            "node_id": str(state.error.node_id) if state.error.node_id is not None else None,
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
            "message": safe_debug_value(event.error.message),
            "node_id": str(event.error.node_id) if event.error.node_id is not None else None,
            "attempt": event.error.attempt,
        }
    return {
        "event_id": str(event.event_id),
        "kind": event.kind,
        "execution_id": str(event.execution_id),
        "workflow_id": str(event.workflow_id),
        "timestamp": event.timestamp.isoformat(),
        "node_id": str(event.node_id) if event.node_id is not None else None,
        "attempt": event.attempt,
        "error": error,
        "output": safe_debug_value(event.output),
        "edge_id": str(event.edge_id) if event.edge_id is not None else None,
        "route_taken": event.route_taken,
        "reason": safe_debug_value(event.reason),
        "iteration": event.iteration,
        "max_iterations": event.max_iterations,
        "schedule_sequence": event.schedule_sequence,
        "delivery_id": str(event.delivery_id) if event.delivery_id is not None else None,
    }
