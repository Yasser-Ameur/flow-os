"""Tests for the execution event bus."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from flowforge.application.events import (
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_NODE_FAILED,
    EventBus,
    ExecutionEvent,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId


def _event(kind: str = KIND_EXECUTION_STARTED, **kwargs: object) -> ExecutionEvent:
    return ExecutionEvent(
        kind=kind,
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        **kwargs,
    )


async def _record(events: list[ExecutionEvent]) -> object:
    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    return handler


async def test_publish_dispatches_to_wildcard_subscribers() -> None:
    events: list[ExecutionEvent] = []
    bus = EventBus()
    handler = await _record(events)
    bus.subscribe(handler)
    event = _event()
    await bus.publish(event)
    assert events == [event]


async def test_publish_dispatches_by_kind() -> None:
    events: list[ExecutionEvent] = []
    bus = EventBus()
    handler = await _record(events)
    bus.subscribe(handler, kind=KIND_NODE_FAILED)
    await bus.publish(_event(kind=KIND_EXECUTION_STARTED))
    assert events == []
    failed = _event(kind=KIND_NODE_FAILED)
    await bus.publish(failed)
    assert events == [failed]


async def test_publish_runs_wildcard_and_kind_subscribers() -> None:
    seen: list[str] = []
    bus = EventBus()

    async def all_handler(event: ExecutionEvent) -> None:
        seen.append(f"all:{event.kind}")

    async def kind_handler(event: ExecutionEvent) -> None:
        seen.append(f"kind:{event.kind}")

    bus.subscribe(all_handler)
    bus.subscribe(kind_handler, kind=KIND_EXECUTION_SUCCEEDED)
    await bus.publish(_event(kind=KIND_EXECUTION_SUCCEEDED))
    assert sorted(seen) == ["all:execution.succeeded", "kind:execution.succeeded"]


async def test_publish_with_no_handlers_is_noop() -> None:
    await EventBus().publish(_event())


async def test_unsubscribe_wildcard() -> None:
    events: list[ExecutionEvent] = []
    bus = EventBus()
    handler = await _record(events)
    bus.subscribe(handler)
    bus.unsubscribe(handler)
    await bus.publish(_event())
    assert events == []


async def test_unsubscribe_by_kind() -> None:
    events: list[ExecutionEvent] = []
    bus = EventBus()
    handler = await _record(events)
    bus.subscribe(handler, kind=KIND_EXECUTION_SUCCEEDED)
    bus.unsubscribe(handler, kind=KIND_EXECUTION_SUCCEEDED)
    await bus.publish(_event(kind=KIND_EXECUTION_SUCCEEDED))
    assert events == []


async def test_unsubscribe_missing_raises() -> None:
    bus = EventBus()
    handler = await _record([])
    with pytest.raises(ValueError, match="not in list"):
        bus.unsubscribe(handler)
    with pytest.raises(KeyError):
        bus.unsubscribe(handler, kind=KIND_EXECUTION_STARTED)


async def test_failing_handler_propagates() -> None:
    bus = EventBus()

    async def boom(event: ExecutionEvent) -> None:
        raise RuntimeError("handler failed")

    bus.subscribe(boom)
    with pytest.raises(RuntimeError, match="handler failed"):
        await bus.publish(_event())


def test_event_defaults() -> None:
    execution_id = ExecutionId(uuid4())
    workflow_id = WorkflowId(uuid4())
    event = ExecutionEvent(
        kind=KIND_EXECUTION_STARTED,
        execution_id=execution_id,
        workflow_id=workflow_id,
    )
    assert event.node_id is None
    assert event.attempt is None
    assert event.error is None
    assert event.output is None
    now = datetime.now(UTC)
    assert event.timestamp - now < timedelta(seconds=1)


def test_event_payload_fields() -> None:
    event = _event(kind=KIND_NODE_FAILED, node_id=NodeId("n1"), attempt=2, error=None)
    assert event.node_id == NodeId("n1")
    assert event.attempt == 2
