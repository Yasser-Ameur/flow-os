"""Internal event bus and execution event payloads.

The executor publishes :class:`ExecutionEvent` instances for every notable
state change so that persistence, observability, and notification concerns can
plug in as subscribers without being coupled to execution internals.

Publishing is asynchronous: subscribers are coroutine functions invoked
concurrently on each event.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from flowforge.domain.execution import ExecutionError
    from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId

KIND_EXECUTION_STARTED = "execution.started"
KIND_EXECUTION_PAUSED = "execution.paused"
KIND_EXECUTION_RESUMED = "execution.resumed"
KIND_EXECUTION_SUCCEEDED = "execution.succeeded"
KIND_EXECUTION_FAILED = "execution.failed"
KIND_EXECUTION_CANCELLED = "execution.cancelled"
KIND_JOB_STARTED = "job.started"
KIND_JOB_SUCCEEDED = "job.succeeded"
KIND_JOB_FAILED = "job.failed"
KIND_NODE_STARTED = "node.started"
KIND_NODE_SUCCEEDED = "node.succeeded"
KIND_NODE_FAILED = "node.failed"
KIND_NODE_TIMED_OUT = "node.timed_out"
KIND_NODE_SKIPPED = "node.skipped"
KIND_NODE_CANCELLED = "node.cancelled"


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    """An immutable notification about a workflow or node state change.

    Attributes:
        kind: Machine-readable event category, one of the ``KIND_*``
            constants.
        execution_id: Execution the event belongs to.
        workflow_id: Workflow being executed.
        timestamp: When the event was produced.
        node_id: Node the event concerns, when applicable.
        attempt: One-based attempt number, when applicable.
        error: Failure recorded, when applicable.
        output: Node output, for successful node events.
    """

    kind: str
    execution_id: ExecutionId
    workflow_id: WorkflowId
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))
    node_id: NodeId | None = None
    attempt: int | None = None
    error: ExecutionError | None = None
    output: object | None = None


type Handler = Callable[[ExecutionEvent], Awaitable[None]]


class EventBus:
    """Dispatches :class:`ExecutionEvent` instances to subscribers.

    Subscribers register either for every event (``kind=None``) or for a
    single kind. On publish all matching handlers are awaited concurrently;
    a failing handler raises out of ``publish`` so callers can decide how to
    react.
    """

    def __init__(self) -> None:
        self._all: list[Handler] = []
        self._by_kind: dict[str, list[Handler]] = {}

    def subscribe(self, handler: Handler, *, kind: str | None = None) -> None:
        """Register ``handler`` for every event or for a single ``kind``."""
        if kind is None:
            self._all.append(handler)
        else:
            self._by_kind.setdefault(kind, []).append(handler)

    def unsubscribe(self, handler: Handler, *, kind: str | None = None) -> None:
        """Remove ``handler``; raises if it was never registered."""
        if kind is None:
            self._all.remove(handler)
        else:
            self._by_kind[kind].remove(handler)

    async def publish(self, event: ExecutionEvent) -> None:
        """Dispatch ``event`` to every matching handler, awaiting all of them."""
        handlers = [*self._all, *self._by_kind.get(event.kind, ())]
        if handlers:
            await asyncio.gather(*(handler(event) for handler in handlers))
