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
    event_from_record,
    event_to_record,
    safe_debug_value,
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


async def test_failing_handler_is_isolated_and_does_not_propagate() -> None:
    """A subscriber's own failure must never escape ``publish``.

    Handlers are isolated from each other and from the publisher (the
    executor, most critically) -- see ``test_publish_isolates_a_raising_subscriber_from_the_rest``
    below for the case where a second handler must still run.
    """
    bus = EventBus()

    async def boom(event: ExecutionEvent) -> None:
        raise RuntimeError("handler failed")

    bus.subscribe(boom)
    await bus.publish(_event())  # must not raise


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


async def test_event_history_is_bounded_per_execution() -> None:
    bus = EventBus(history_limit=2)
    first = _event()
    second = ExecutionEvent(
        kind=KIND_NODE_FAILED,
        execution_id=first.execution_id,
        workflow_id=first.workflow_id,
    )
    third = ExecutionEvent(
        kind=KIND_EXECUTION_SUCCEEDED,
        execution_id=first.execution_id,
        workflow_id=first.workflow_id,
    )

    await bus.publish(first)
    await bus.publish(second)
    await bus.publish(third)

    assert bus.history(first.execution_id) == (second, third)
    snapshot = bus.history_snapshot(first.execution_id)
    assert snapshot.retained == 2
    assert snapshot.dropped == 1


async def test_subscribe_with_history_does_not_duplicate_future_events() -> None:
    bus = EventBus()
    previous = _event()
    await bus.publish(previous)
    received: list[ExecutionEvent] = []

    async def handler(event: ExecutionEvent) -> None:
        received.append(event)

    replay = bus.subscribe_with_history(previous.execution_id, handler)
    future = ExecutionEvent(
        kind=KIND_EXECUTION_SUCCEEDED,
        execution_id=previous.execution_id,
        workflow_id=previous.workflow_id,
    )
    await bus.publish(future)
    bus.unsubscribe_execution(previous.execution_id, handler)

    assert replay == (previous,)
    assert received == [future]


async def test_event_history_bounds_number_of_executions() -> None:
    bus = EventBus(max_execution_histories=1)
    old = _event()
    new = _event()
    await bus.publish(old)
    await bus.publish(new)

    assert bus.history(old.execution_id) == ()
    assert bus.history(new.execution_id) == (new,)


def test_safe_debug_value_redacts_cycles_and_caps_output() -> None:
    value: dict[str, object] = {
        "access_token": "should-not-leak",
        "nested": {"password": "also-secret"},
        "long": "x" * 500,
    }
    value["self"] = value

    rendered = safe_debug_value(value, max_chars=180, max_string_chars=100)
    text = str(rendered)

    assert "should-not-leak" not in text
    assert "also-secret" not in text
    assert "[REDACTED]" in text
    assert len(text) <= 180
    assert "truncated" in text


def test_event_record_roundtrip_is_safe_and_keeps_replay_identity() -> None:
    output: dict[str, object] = {"password": "secret"}
    output["self"] = output
    event = _event(output=output)

    restored = event_from_record(event_to_record(event))

    assert restored.event_id == event.event_id
    assert restored.execution_id == event.execution_id
    assert restored.output == {"password": "[REDACTED]", "self": "[Circular]"}


async def test_durable_store_replays_across_bus_restart_with_drop_metadata() -> None:
    from flowforge.infrastructure.repositories import InMemoryExecutionRepository

    store = InMemoryExecutionRepository()
    first_bus = EventBus(history_limit=2, history_store=store)
    first = _event()
    second = ExecutionEvent(
        kind=KIND_NODE_FAILED,
        execution_id=first.execution_id,
        workflow_id=first.workflow_id,
    )
    third = ExecutionEvent(
        kind=KIND_EXECUTION_SUCCEEDED,
        execution_id=first.execution_id,
        workflow_id=first.workflow_id,
    )
    for event in (first, second, third):
        await first_bus.publish(event)

    async def handler(event: ExecutionEvent) -> None:
        raise AssertionError(f"unexpected live event {event.kind}")

    restarted_bus = EventBus(history_limit=2, history_store=store)
    replay = await restarted_bus.subscribe_with_replay(first.execution_id, handler)
    restarted_bus.unsubscribe_execution(first.execution_id, handler)

    assert [event.event_id for event in replay.events] == [second.event_id, third.event_id]
    assert replay.retained == 2
    assert replay.dropped == 1


async def test_publish_isolates_a_raising_subscriber_from_the_rest(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A subscriber's own failure must not stop other subscribers or `publish`."""
    bus = EventBus()
    called: list[str] = []

    async def failing(event: ExecutionEvent) -> None:
        raise RuntimeError("submit failed")

    async def other(event: ExecutionEvent) -> None:
        called.append("other")

    bus.subscribe(failing)
    bus.subscribe(other)
    event = _event()

    with caplog.at_level("ERROR", logger="flowforge.application.events"):
        await bus.publish(event)  # must not raise

    assert called == ["other"]
    assert "failing" in caplog.text
    assert event.kind in caplog.text


async def test_publish_never_raises_out_of_a_single_failing_subscriber() -> None:
    bus = EventBus()

    async def failing(event: ExecutionEvent) -> None:
        raise RuntimeError("boom")

    bus.subscribe(failing)

    await bus.publish(_event())  # must not raise
