"""Internal event bus and execution event payloads.

The executor publishes :class:`ExecutionEvent` instances for every notable
state change so that persistence, observability, and notification concerns can
plug in as subscribers without being coupled to execution internals.

Publishing is asynchronous: subscribers are coroutine functions invoked
concurrently on each event.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
from collections import OrderedDict, deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from itertools import islice
from threading import RLock
from typing import TYPE_CHECKING, Protocol, runtime_checkable
from uuid import UUID, uuid4

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from flowforge.domain.execution import ExecutionError
    from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId

KIND_EXECUTION_STARTED = "execution.started"
KIND_EXECUTION_PAUSED = "execution.paused"
KIND_EXECUTION_RESUMED = "execution.resumed"
KIND_EXECUTION_SUCCEEDED = "execution.succeeded"
KIND_EXECUTION_FAILED = "execution.failed"
KIND_EXECUTION_CANCELLED = "execution.cancelled"
KIND_JOB_STARTED = "job.started"
KIND_JOB_SUCCEEDED = "job.succeeded"
KIND_JOB_FAILED = "job.failed"
KIND_JOB_LEASE_LOST = "job.lease_lost"
"""A worker finished a job whose lease it no longer held.

Its visibility window elapsed mid-run and another worker took the job over, so
this run's side effects happened alongside a second, concurrent run of the same
execution. That duplicate is the documented at-least-once contract rather than
a fault, but it is not something to discover by accident: the event is what
lets an operator see that a workflow ran twice, and it usually means the
visibility window is shorter than the work it is covering.
"""
KIND_NODE_STARTED = "node.started"
KIND_NODE_SUCCEEDED = "node.succeeded"
KIND_NODE_FAILED = "node.failed"
KIND_NODE_TIMED_OUT = "node.timed_out"
KIND_NODE_SKIPPED = "node.skipped"
KIND_NODE_CANCELLED = "node.cancelled"
KIND_NODE_WAITING = "node.waiting"
"""A node suspended itself (``core.wait``), pausing the run for a decision.

Published once the node's attempt is marked ``WAITING``; the enclosing
execution then publishes ``execution.paused``. The run resumes when a caller
posts a payload to ``POST /executions/{execution_id}/resume``.
"""
#: A node whose outcome was lost rather than reported, and whose declared
#: effect makes repeating it unsafe. Operators should treat the node's
#: external side effect as *possibly applied*.
KIND_NODE_UNKNOWN = "node.unknown"
KIND_ROUTE_EVALUATED = "route.evaluated"
KIND_LOOP_ITERATION_STARTED = "loop.iteration.started"
KIND_LOOP_ITERATION_COMPLETED = "loop.iteration.completed"
KIND_LOOP_EXITED = "loop.exited"
KIND_LOOP_EXHAUSTED = "loop.exhausted"
KIND_PLUGIN_PROGRESS = "plugin.progress"
KIND_PLUGIN_LOG = "plugin.log"
KIND_PLUGIN_STATUS = "plugin.status"

DEFAULT_EVENT_HISTORY_LIMIT = 256
DEFAULT_EVENT_HISTORY_EXECUTIONS = 1024
DEFAULT_DEBUG_MAX_CHARS = 12_000
_REDACTED = "[REDACTED]"
_SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "apikey",
        "authorization",
        "credential",
        "credentials",
        "password",
        "private_key",
        "refresh_token",
        "secret",
        "token",
        "access_token",
    }
)

logger = logging.getLogger(__name__)


def _sensitive_key(key: object) -> bool:
    normalized = str(key).strip().lower().replace("-", "_").replace(" ", "_")
    return normalized in _SENSITIVE_KEYS or any(
        normalized.endswith(f"_{suffix}")
        for suffix in ("password", "secret", "token", "credential", "api_key", "private_key")
    )


def safe_debug_value(
    value: object,
    *,
    max_chars: int = DEFAULT_DEBUG_MAX_CHARS,
    max_depth: int = 6,
    max_entries: int = 50,
    max_string_chars: int = 2_000,
) -> object:
    """Return a bounded, redacted, JSON-safe representation of debug data.

    Execution outputs and plugin diagnostics are not trusted to be JSON-safe:
    they can contain cycles, custom objects, huge collections, or credentials.
    This helper makes them safe before they enter event history or a websocket.
    If the final JSON form still exceeds ``max_chars``, a bounded preview string
    is returned instead of an invalid, partially-truncated JSON structure.
    """
    if min(max_chars, max_depth, max_entries, max_string_chars) <= 0:
        raise ValueError("safe debug limits must be positive")
    active: set[int] = set()

    def bounded(item: object, depth: int) -> object:
        if item is None or isinstance(item, (bool, int)):
            return item
        if isinstance(item, float):
            return item if math.isfinite(item) else str(item)
        if isinstance(item, str):
            if len(item) <= max_string_chars:
                return item
            omitted = len(item) - max_string_chars
            return f"{item[:max_string_chars]}… [{omitted} chars omitted]"
        if isinstance(item, bytes):
            return bounded(item.decode("utf-8", errors="replace"), depth)
        if isinstance(item, datetime):
            return item.isoformat()
        if isinstance(item, (UUID, Enum)):
            return bounded(item.value if isinstance(item, Enum) else str(item), depth)
        if depth >= max_depth:
            return "[Max depth reached]"

        identity = id(item)
        if identity in active:
            return "[Circular]"
        if isinstance(item, Mapping):
            active.add(identity)
            try:
                mapping_result: dict[str, object] = {}
                entries = list(islice(item.items(), max_entries))
                for raw_key, raw_value in entries:
                    key = str(raw_key)
                    mapping_result[key] = (
                        _REDACTED if _sensitive_key(key) else bounded(raw_value, depth + 1)
                    )
                if len(item) > max_entries:
                    mapping_result["…"] = f"[{len(item) - max_entries} properties omitted]"
                return mapping_result
            except Exception:
                return "[Unreadable mapping]"
            finally:
                active.discard(identity)
        if isinstance(item, Sequence) and not isinstance(item, (str, bytes, bytearray)):
            active.add(identity)
            try:
                sequence_result = [bounded(entry, depth + 1) for entry in item[:max_entries]]
                if len(item) > max_entries:
                    sequence_result.append(f"[{len(item) - max_entries} items omitted]")
                return sequence_result
            except Exception:
                return "[Unreadable sequence]"
            finally:
                active.discard(identity)
        try:
            rendered = repr(item)
        except Exception:
            return "[Unreadable object]"
        return bounded(rendered, depth)

    converted = bounded(value, 0)
    try:
        encoded = json.dumps(converted, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError):
        return "[Output could not be serialized safely]"
    if len(encoded) <= max_chars:
        return converted
    suffix = "… [output truncated]"
    preview_length = max(0, max_chars - len(suffix))
    return f"{encoded[:preview_length]}{suffix}"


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
        delivery_id: The run that published this event -- one per claim of the
            job, or one per direct ``execute`` call. ``schedule_sequence`` is
            dense and strictly increasing *within* a delivery and nowhere
            wider: duplicate delivery puts two live publishers on one
            ``execution_id``, each numbering its own events, so the ids repeat
            across them and read in arrival order they go backwards. Without
            this field a consumer cannot tell the two apart, and
            de-duplicating on ``(execution_id, schedule_sequence)`` drops real
            events. ``None`` only for events built by hand.
    """

    kind: str
    execution_id: ExecutionId
    workflow_id: WorkflowId
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))
    node_id: NodeId | None = None
    attempt: int | None = None
    error: ExecutionError | None = None
    output: object | None = None
    edge_id: EdgeId | None = None
    route_taken: bool | None = None
    reason: str | None = None
    iteration: int | None = None
    max_iterations: int | None = None
    schedule_sequence: int | None = None
    delivery_id: UUID | None = None
    event_id: UUID = field(default_factory=uuid4)


type Handler = Callable[[ExecutionEvent], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class StoredEventRecords:
    """Safely serialized retained records and the number already discarded."""

    records: tuple[Mapping[str, object], ...] = ()
    dropped: int = 0


@dataclass(frozen=True, slots=True)
class EventHistory:
    """Replayable execution events with explicit retention metadata."""

    events: tuple[ExecutionEvent, ...] = ()
    dropped: int = 0

    @property
    def retained(self) -> int:
        """Return the number of events available for replay."""
        return len(self.events)


@runtime_checkable
class EventHistoryStore(Protocol):
    """Durable record store implemented by execution repositories."""

    async def append_event_record(
        self,
        execution_id: ExecutionId,
        record: Mapping[str, object],
        *,
        limit: int,
    ) -> None:
        """Append one JSON-safe record, pruning older records to ``limit``."""
        ...

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        """Return retained records and the cumulative number pruned."""
        ...


def event_to_record(event: ExecutionEvent) -> dict[str, object]:
    """Serialize an event into a bounded, redacted, JSON-safe record."""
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


def event_from_record(record: Mapping[str, object]) -> ExecutionEvent:
    """Rebuild an execution event from a persisted safe record."""
    from flowforge.domain.execution import ErrorKind, ExecutionError
    from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId

    raw_error = record.get("error")
    error = None
    if isinstance(raw_error, Mapping):
        raw_error_node = raw_error.get("node_id")
        error = ExecutionError(
            kind=ErrorKind(str(raw_error["kind"])),
            message=str(raw_error.get("message", "")),
            node_id=NodeId(str(raw_error_node)) if raw_error_node is not None else None,
            attempt=_optional_int(raw_error.get("attempt")),
        )
    raw_node_id = record.get("node_id")
    raw_edge_id = record.get("edge_id")
    raw_route_taken = record.get("route_taken")
    timestamp = datetime.fromisoformat(str(record["timestamp"]))
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    return ExecutionEvent(
        event_id=UUID(str(record["event_id"])),
        kind=str(record["kind"]),
        execution_id=ExecutionId(UUID(str(record["execution_id"]))),
        workflow_id=WorkflowId(UUID(str(record["workflow_id"]))),
        timestamp=timestamp,
        node_id=NodeId(str(raw_node_id)) if raw_node_id is not None else None,
        attempt=_optional_int(record.get("attempt")),
        error=error,
        output=record.get("output"),
        edge_id=EdgeId(str(raw_edge_id)) if raw_edge_id is not None else None,
        route_taken=raw_route_taken if isinstance(raw_route_taken, bool) else None,
        reason=str(record["reason"]) if record.get("reason") is not None else None,
        iteration=_optional_int(record.get("iteration")),
        max_iterations=_optional_int(record.get("max_iterations")),
        schedule_sequence=_optional_int(record.get("schedule_sequence")),
        delivery_id=_optional_uuid(record.get("delivery_id")),
    )


def _optional_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _optional_uuid(value: object) -> UUID | None:
    """Read a publisher id from a record written before the field existed."""
    if value is None:
        return None
    try:
        return UUID(str(value))
    except ValueError:
        return None


class EventBus:
    """Dispatches :class:`ExecutionEvent` instances to subscribers.

    Subscribers register either for every event (``kind=None``) or for a
    single kind. On publish all matching handlers are awaited concurrently;
    a failing handler raises out of ``publish`` so callers can decide how to
    react.
    """

    def __init__(
        self,
        *,
        history_limit: int = DEFAULT_EVENT_HISTORY_LIMIT,
        max_execution_histories: int = DEFAULT_EVENT_HISTORY_EXECUTIONS,
        history_store: EventHistoryStore | None = None,
    ) -> None:
        if history_limit <= 0:
            raise ValueError("history_limit must be positive")
        if max_execution_histories <= 0:
            raise ValueError("max_execution_histories must be positive")
        self._all: list[Handler] = []
        self._by_kind: dict[str, list[Handler]] = {}
        self._by_execution: dict[ExecutionId, list[Handler]] = {}
        self._history: OrderedDict[ExecutionId, deque[ExecutionEvent]] = OrderedDict()
        self._dropped: dict[ExecutionId, int] = {}
        self._history_limit = history_limit
        self._max_execution_histories = max_execution_histories
        self._history_store = history_store
        # Publish can be called from executor threads and websocket tests use a
        # different event loop. A synchronous lock keeps subscribe+history
        # capture atomic without binding the bus to one asyncio loop.
        self._lock = RLock()

    def subscribe(self, handler: Handler, *, kind: str | None = None) -> None:
        """Register ``handler`` for every event or for a single ``kind``."""
        with self._lock:
            if kind is None:
                self._all.append(handler)
            else:
                self._by_kind.setdefault(kind, []).append(handler)

    def unsubscribe(self, handler: Handler, *, kind: str | None = None) -> None:
        """Remove ``handler``; raises if it was never registered."""
        with self._lock:
            if kind is None:
                self._all.remove(handler)
            else:
                self._by_kind[kind].remove(handler)

    def history(self, execution_id: ExecutionId) -> tuple[ExecutionEvent, ...]:
        """Return the retained events for one execution, oldest first."""
        with self._lock:
            return tuple(self._history.get(execution_id, ()))

    def history_snapshot(self, execution_id: ExecutionId) -> EventHistory:
        """Return process-local replay events and explicit truncation metadata."""
        with self._lock:
            return EventHistory(
                events=tuple(self._history.get(execution_id, ())),
                dropped=self._dropped.get(execution_id, 0),
            )

    def subscribe_with_history(
        self, execution_id: ExecutionId, handler: Handler
    ) -> tuple[ExecutionEvent, ...]:
        """Atomically subscribe to an execution and return its retained history.

        No publish can land between registration and the history snapshot: an
        event is therefore present in exactly one of the returned replay or a
        subsequent handler invocation.
        """
        with self._lock:
            self._by_execution.setdefault(execution_id, []).append(handler)
            return tuple(self._history.get(execution_id, ()))

    async def subscribe_with_replay(
        self, execution_id: ExecutionId, handler: Handler
    ) -> EventHistory:
        """Atomically subscribe, then load durable bounded replay metadata.

        Events published while durable storage is loading are delivered to
        ``handler``. A stable ``event_id`` lets stream consumers discard the
        rare overlap where the same event is both loaded and delivered live.
        """
        with self._lock:
            self._by_execution.setdefault(execution_id, []).append(handler)
            local = EventHistory(
                events=tuple(self._history.get(execution_id, ())),
                dropped=self._dropped.get(execution_id, 0),
            )
        if self._history_store is None:
            return local
        try:
            stored = await self._history_store.load_event_records(execution_id)
        except Exception:
            logger.exception("failed to load durable event history for %s", execution_id)
            return local

        events: list[ExecutionEvent] = []
        invalid = 0
        for record in stored.records:
            try:
                events.append(event_from_record(record))
            except (KeyError, TypeError, ValueError):
                invalid += 1
                logger.warning("discarding invalid persisted event for %s", execution_id)
        known = {event.event_id for event in events}
        events.extend(event for event in local.events if event.event_id not in known)
        dropped = stored.dropped + invalid
        overflow = max(0, len(events) - self._history_limit)
        if overflow:
            events = events[overflow:]
            dropped += overflow
        return EventHistory(events=tuple(events), dropped=dropped)

    def unsubscribe_execution(self, execution_id: ExecutionId, handler: Handler) -> None:
        """Remove an execution-scoped subscription."""
        with self._lock:
            handlers = self._by_execution[execution_id]
            handlers.remove(handler)
            if not handlers:
                del self._by_execution[execution_id]

    async def publish(self, event: ExecutionEvent) -> None:
        """Dispatch ``event`` to every matching handler, awaiting all of them.

        A handler's own failure never propagates out of ``publish``: handlers
        are isolated from each other and from the publisher. A subscriber
        (a notification, a metric, an error-workflow trigger) that raises must
        not take down whatever published the event -- most critically the
        executor, which reports a run's outcome right after publishing its
        terminal event. Each failure is logged with the event kind and the
        handler that raised, and every other handler still runs.
        """
        if self._history_store is not None:
            try:
                await self._history_store.append_event_record(
                    event.execution_id,
                    event_to_record(event),
                    limit=self._history_limit,
                )
            except Exception:
                # Diagnostics must not change workflow execution semantics.
                # Keep the process-local replay and subscribers working while
                # surfacing the durability failure to operators.
                logger.exception("failed to persist event history for %s", event.execution_id)
        with self._lock:
            history = self._history.get(event.execution_id)
            if history is None:
                history = deque(maxlen=self._history_limit)
                self._history[event.execution_id] = history
            if len(history) == self._history_limit:
                self._dropped[event.execution_id] = self._dropped.get(event.execution_id, 0) + 1
            history.append(event)
            self._history.move_to_end(event.execution_id)
            while len(self._history) > self._max_execution_histories:
                evicted, _ = self._history.popitem(last=False)
                self._dropped.pop(evicted, None)
            handlers = [
                *self._all,
                *self._by_kind.get(event.kind, ()),
                *self._by_execution.get(event.execution_id, ()),
            ]
        if handlers:
            results = await asyncio.gather(
                *(handler(event) for handler in handlers), return_exceptions=True
            )
            for handler, result in zip(handlers, results, strict=True):
                if isinstance(result, BaseException):
                    logger.error(
                        "event handler %s failed for %s event on execution %s",
                        getattr(handler, "__qualname__", repr(handler)),
                        event.kind,
                        event.execution_id,
                        exc_info=result,
                    )
