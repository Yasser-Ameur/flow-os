"""Tests for the execution event bus."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from flowforge.application import events as events_module
from flowforge.application.events import (
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_NODE_FAILED,
    EventBus,
    ExecutionEvent,
    StoredEventRecords,
    event_from_record,
    event_to_record,
    safe_debug_value,
)
from flowforge.domain.execution import ErrorKind, ExecutionError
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


# --- EventBus construction guards -------------------------------------------


def test_event_bus_rejects_non_positive_history_limit() -> None:
    with pytest.raises(ValueError, match="history_limit"):
        EventBus(history_limit=0)


def test_event_bus_rejects_non_positive_max_execution_histories() -> None:
    with pytest.raises(ValueError, match="max_execution_histories"):
        EventBus(max_execution_histories=0)


# --- safe_debug_value edge cases --------------------------------------------


def test_safe_debug_value_rejects_non_positive_limits() -> None:
    with pytest.raises(ValueError, match="safe debug limits"):
        safe_debug_value("x", max_chars=0)


def test_safe_debug_value_decodes_bytes() -> None:
    assert safe_debug_value(b"hello") == "hello"


def test_safe_debug_value_stringifies_non_finite_floats() -> None:
    assert safe_debug_value(float("inf")) == "inf"
    assert safe_debug_value(float("nan")) == "nan"


def test_safe_debug_value_falls_back_to_repr_for_unknown_objects() -> None:
    class Plain:
        def __repr__(self) -> str:
            return "Plain()"

    assert safe_debug_value(Plain()) == "Plain()"


def test_safe_debug_value_renders_datetime_as_isoformat() -> None:
    when = datetime(2024, 1, 1, tzinfo=UTC)
    assert safe_debug_value(when) == when.isoformat()


def test_safe_debug_value_renders_uuid_and_enum_by_value() -> None:
    uid = uuid4()
    assert safe_debug_value(uid) == str(uid)
    assert safe_debug_value(ErrorKind.TIMEOUT) == ErrorKind.TIMEOUT.value


def test_safe_debug_value_caps_recursion_depth() -> None:
    nested: dict[str, object] = {}
    cursor = nested
    for _ in range(10):
        cursor["child"] = {}
        cursor = cursor["child"]  # type: ignore[assignment]
    rendered = safe_debug_value(nested, max_depth=2)
    # walk down to where recursion was cut off
    level = rendered
    for _ in range(2):
        assert isinstance(level, dict)
        level = level["child"]
    assert level == "[Max depth reached]"


def test_safe_debug_value_truncates_large_mapping_and_sequence() -> None:
    mapping = {str(i): i for i in range(5)}
    rendered = safe_debug_value(mapping, max_entries=2)
    assert isinstance(rendered, dict)
    assert "…" in rendered
    assert rendered["…"] == "[3 properties omitted]"

    sequence = list(range(5))
    rendered_seq = safe_debug_value(sequence, max_entries=2)
    assert isinstance(rendered_seq, list)
    assert rendered_seq[-1] == "[3 items omitted]"


class _ExplodingMapping(Mapping[str, object]):
    def __getitem__(self, key: str) -> object:
        raise AssertionError("not used")

    def __iter__(self):  # type: ignore[no-untyped-def]
        raise AssertionError("not used")

    def __len__(self) -> int:
        return 1

    def items(self):  # type: ignore[no-untyped-def]
        raise RuntimeError("boom")


class _ExplodingSequence(Sequence[object]):
    def __getitem__(self, index: object) -> object:
        raise RuntimeError("boom")

    def __len__(self) -> int:
        return 1


class _ExplodingRepr:
    def __repr__(self) -> str:
        raise RuntimeError("boom")


def test_safe_debug_value_handles_unreadable_mapping() -> None:
    assert safe_debug_value(_ExplodingMapping()) == "[Unreadable mapping]"


def test_safe_debug_value_handles_unreadable_sequence() -> None:
    assert safe_debug_value(_ExplodingSequence()) == "[Unreadable sequence]"


def test_safe_debug_value_handles_unreadable_object() -> None:
    assert safe_debug_value(_ExplodingRepr()) == "[Unreadable object]"


def test_safe_debug_value_falls_back_to_preview_when_unserializable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _raise(*args: object, **kwargs: object) -> str:
        raise TypeError("not serializable")

    monkeypatch.setattr(events_module.json, "dumps", _raise)
    assert safe_debug_value({"a": 1}) == "[Output could not be serialized safely]"


# --- record round-trip edge cases -------------------------------------------


def test_event_record_roundtrip_preserves_error_node_id() -> None:
    error = ExecutionError(kind=ErrorKind.RUNTIME, message="boom", node_id=NodeId("n1"), attempt=1)
    event = _event(kind=KIND_NODE_FAILED, error=error)

    restored = event_from_record(event_to_record(event))

    assert restored.error is not None
    assert restored.error.node_id == NodeId("n1")
    assert restored.error.attempt == 1


def test_event_from_record_treats_naive_timestamp_as_utc() -> None:
    record = event_to_record(_event())
    record = dict(record)
    record["timestamp"] = "2024-01-01T00:00:00"  # no offset -> naive

    restored = event_from_record(record)

    assert restored.timestamp.tzinfo is UTC


def test_optional_uuid_returns_none_for_unparsable_value() -> None:
    assert events_module._optional_uuid("not-a-uuid") is None
    assert events_module._optional_uuid(str(uuid4())) is not None


# --- subscribe_with_replay edge cases ----------------------------------------


async def test_subscribe_with_replay_without_history_store_returns_local_only() -> None:
    bus = EventBus()
    previous = _event()
    await bus.publish(previous)

    async def handler(event: ExecutionEvent) -> None:
        pass

    replay = await bus.subscribe_with_replay(previous.execution_id, handler)
    bus.unsubscribe_execution(previous.execution_id, handler)

    assert replay.events == (previous,)
    assert replay.dropped == 0


class _FailingLoadStore:
    async def append_event_record(
        self, execution_id: ExecutionId, record: Mapping[str, object], *, limit: int
    ) -> None:
        return None

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        raise RuntimeError("store unavailable")


async def test_subscribe_with_replay_falls_back_to_local_when_store_load_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bus = EventBus(history_store=_FailingLoadStore())
    previous = _event()
    await bus.publish(previous)

    async def handler(event: ExecutionEvent) -> None:
        pass

    with caplog.at_level("ERROR", logger="flowforge.application.events"):
        replay = await bus.subscribe_with_replay(previous.execution_id, handler)
    bus.unsubscribe_execution(previous.execution_id, handler)

    assert replay.events == (previous,)
    assert "failed to load durable event history" in caplog.text


class _StaticLoadStore:
    def __init__(self, records: tuple[Mapping[str, object], ...], *, dropped: int = 0) -> None:
        self._records = records
        self._dropped = dropped

    async def append_event_record(
        self, execution_id: ExecutionId, record: Mapping[str, object], *, limit: int
    ) -> None:
        return None

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        return StoredEventRecords(records=self._records, dropped=self._dropped)


async def test_subscribe_with_replay_discards_unparsable_stored_records(
    caplog: pytest.LogCaptureFixture,
) -> None:
    good = _event()
    good_record = event_to_record(good)
    bad_record = {"kind": "not enough fields"}
    store = _StaticLoadStore((good_record, bad_record))
    bus = EventBus(history_store=store)

    async def handler(event: ExecutionEvent) -> None:
        pass

    with caplog.at_level("WARNING", logger="flowforge.application.events"):
        replay = await bus.subscribe_with_replay(good.execution_id, handler)
    bus.unsubscribe_execution(good.execution_id, handler)

    assert [event.event_id for event in replay.events] == [good.event_id]
    assert replay.dropped == 1
    assert "discarding invalid persisted event" in caplog.text


async def test_subscribe_with_replay_trims_overflow_beyond_history_limit() -> None:
    execution_id = ExecutionId(uuid4())
    workflow_id = WorkflowId(uuid4())
    records = tuple(
        event_to_record(
            ExecutionEvent(
                kind=KIND_EXECUTION_STARTED, execution_id=execution_id, workflow_id=workflow_id
            )
        )
        for _ in range(3)
    )
    store = _StaticLoadStore(records)
    bus = EventBus(history_limit=2, history_store=store)

    async def handler(event: ExecutionEvent) -> None:
        pass

    replay = await bus.subscribe_with_replay(execution_id, handler)
    bus.unsubscribe_execution(execution_id, handler)

    assert replay.retained == 2
    assert replay.dropped == 1


class _FailingAppendStore:
    async def append_event_record(
        self, execution_id: ExecutionId, record: Mapping[str, object], *, limit: int
    ) -> None:
        raise RuntimeError("write failed")

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        return StoredEventRecords()


async def test_publish_survives_history_store_append_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bus = EventBus(history_store=_FailingAppendStore())
    event = _event()

    with caplog.at_level("ERROR", logger="flowforge.application.events"):
        await bus.publish(event)  # must not raise

    assert bus.history(event.execution_id) == (event,)
    assert "failed to persist event history" in caplog.text
