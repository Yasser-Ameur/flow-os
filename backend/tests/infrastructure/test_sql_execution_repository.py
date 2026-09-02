"""Tests for the SQLAlchemy-backed execution repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality (the SQL adapter rebuilds fresh domain objects instead of returning
stored references). ``started_at``/``finished_at`` are normalised to UTC on
read because SQLite drops timezone information.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.models import ExecutionRow
from flowforge.infrastructure.persistence import SqlExecutionRepository
from flowforge.infrastructure.persistence.workflows import SqlWorkflowRepository
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class _NoopRunner:
    """Node runner that always succeeds."""

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class NoopRegistry:
    """Registry resolving every node type to a successful no-op runner."""

    def get(self, node_type: str) -> object:
        return _NoopRunner()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> list[object]:
        return [_NoopRunner()]


def _state(
    *,
    execution_id: ExecutionId | None = None,
    workflow_id: WorkflowId | None = None,
    status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
    error: ExecutionError | None = None,
    workflow_version: int | None = None,
    workflow_snapshot: dict[str, object] | None = None,
    schedule_sequence: int = 0,
    trigger: str = "manual",
    inputs: dict[str, object] | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id or ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=started_at or datetime.now(UTC),
        finished_at=finished_at,
        error=error,
        workflow_version=workflow_version,
        workflow_snapshot=workflow_snapshot or {},
        schedule_sequence=schedule_sequence,
        trigger=trigger,
        inputs=inputs or {},
    )


async def test_execution_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(
        workflow_version=7,
        workflow_snapshot={"name": "original", "nodes": [{"id": "a"}]},
        schedule_sequence=23,
    )

    await repo.save(state)

    assert await repo.get(state.execution_id) == state


async def test_execution_identity_cannot_be_overwritten(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(
        workflow_version=1,
        workflow_snapshot={"name": "original"},
        schedule_sequence=5,
    )
    await repo.save(state)

    with pytest.raises(ValueError, match="workflow version is immutable"):
        await repo.save(
            _state(
                execution_id=state.execution_id,
                workflow_id=state.workflow_id,
                workflow_version=2,
                workflow_snapshot={"name": "edited"},
                schedule_sequence=6,
            )
        )
    with pytest.raises(ValueError, match="schedule_sequence cannot move backwards"):
        await repo.save(
            _state(
                execution_id=state.execution_id,
                workflow_id=state.workflow_id,
                workflow_version=1,
                workflow_snapshot={"name": "original"},
                schedule_sequence=4,
            )
        )


async def test_execution_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)

    with pytest.raises(KeyError):
        await repo.get(ExecutionId(uuid4()))


async def test_execution_trigger_and_inputs_round_trip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(trigger="cron", inputs={"order_id": "o-1"})

    await repo.save(state)

    restored = await repo.get(state.execution_id)
    assert restored.trigger == "cron"
    assert restored.inputs == {"order_id": "o-1"}


async def test_execution_inputs_are_immutable_once_recorded(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A resume's own payload must not replace the run's original inputs."""
    repo = SqlExecutionRepository(session_factory)
    first = _state(status=ExecutionStatus.PAUSED, trigger="webhook", inputs={"customer": "acme"})
    resumed = _state(
        execution_id=first.execution_id,
        workflow_id=first.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
        trigger="resume",
        inputs={"decision": "approved"},
    )

    await repo.save(first)
    await repo.save(resumed)

    restored = await repo.get(first.execution_id)
    assert restored.trigger == "resume"
    assert restored.inputs == {"customer": "acme"}


async def test_execution_inputs_are_redacted_before_storage(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(inputs={"api_key": "sk-super-secret", "amount": 5})

    await repo.save(state)

    restored = await repo.get(state.execution_id)
    assert restored.inputs["api_key"] == "[REDACTED]"
    assert restored.inputs["amount"] == 5


async def test_execution_row_predating_the_columns_reads_back_as_manual_and_empty(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A row written before ``trigger``/``inputs`` existed is not corrupt data."""
    execution_id = ExecutionId(uuid4())
    async with session_factory() as session:
        session.add(
            ExecutionRow(
                execution_id=execution_id,
                workflow_id=WorkflowId(uuid4()),
                status=ExecutionStatus.SUCCEEDED.value,
                started_at=datetime.now(UTC),
            )
        )
        await session.commit()

    repo = SqlExecutionRepository(session_factory)
    restored = await repo.get(execution_id)

    assert restored.trigger == "manual"
    assert restored.inputs == {}


async def test_execution_transition_succeeds_on_a_matching_status(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    assert await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    )
    assert (await repo.get(state.execution_id)).status is ExecutionStatus.PENDING


async def test_execution_transition_fails_on_a_mismatched_status(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.RUNNING)
    await repo.save(state)

    assert not await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    )
    assert (await repo.get(state.execution_id)).status is ExecutionStatus.RUNNING


async def test_execution_transition_only_one_of_two_racers_wins(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The exact race two concurrent resume requests run against the row: a
    single ``UPDATE ... WHERE status = :expected`` admits only one writer."""
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    results = await asyncio.gather(
        repo.transition(
            state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
        ),
        repo.transition(
            state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
        ),
    )

    assert sorted(results) == [False, True]


async def test_execution_transition_to_cancelled_sets_finished_at(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    assert await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.CANCELLED
    )
    cancelled = await repo.get(state.execution_id)
    assert cancelled.status is ExecutionStatus.CANCELLED
    assert cancelled.finished_at is not None


async def test_request_cancel_stamps_the_flag_for_pending_or_running(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    pending = _state(status=ExecutionStatus.PENDING)
    running = _state(status=ExecutionStatus.RUNNING)
    await repo.save(pending)
    await repo.save(running)

    assert await repo.request_cancel(pending.execution_id) is True
    assert await repo.request_cancel(running.execution_id) is True

    assert (await repo.get(pending.execution_id)).cancel_requested_at is not None
    assert (await repo.get(running.execution_id)).cancel_requested_at is not None


async def test_request_cancel_refuses_a_paused_or_terminal_execution(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    paused = _state(status=ExecutionStatus.PAUSED)
    finished = _state(status=ExecutionStatus.SUCCEEDED)
    await repo.save(paused)
    await repo.save(finished)

    assert await repo.request_cancel(paused.execution_id) is False
    assert await repo.request_cancel(finished.execution_id) is False
    assert (await repo.get(paused.execution_id)).cancel_requested_at is None
    assert (await repo.get(finished.execution_id)).cancel_requested_at is None


async def test_request_cancel_fails_for_an_unknown_execution(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)

    assert await repo.request_cancel(ExecutionId(uuid4())) is False


async def test_request_cancel_survives_an_unrelated_lifecycle_save(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Mirrors the in-memory adapter's test of the same name: a save the
    scheduler makes for unrelated reasons must not clobber a cancel request
    that landed between the caller's read and this write."""
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.PENDING)
    await repo.save(state)
    assert await repo.request_cancel(state.execution_id) is True

    await repo.save(
        _state(
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            status=ExecutionStatus.PENDING,
        )
    )

    assert (await repo.get(state.execution_id)).cancel_requested_at is not None


async def test_execution_save_to_terminal_status_clears_cancel_flag(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(status=ExecutionStatus.RUNNING)
    await repo.save(state)
    assert await repo.request_cancel(state.execution_id) is True

    await repo.save(
        _state(
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            status=ExecutionStatus.CANCELLED,
        )
    )

    assert (await repo.get(state.execution_id)).cancel_requested_at is None


async def test_execution_save_replaces_snapshot(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    running = _state(status=ExecutionStatus.RUNNING)
    finished = _state(
        execution_id=running.execution_id,
        workflow_id=running.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
        finished_at=datetime(2026, 1, 1, 2, 0, tzinfo=UTC),
    )

    await repo.save(running)
    await repo.save(finished)

    assert await repo.get(running.execution_id) == finished


async def test_execution_list_is_newest_first_and_filters_by_workflow(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    workflow = WorkflowId(uuid4())
    other = WorkflowId(uuid4())
    base = datetime(2026, 1, 1, tzinfo=UTC)
    old = _state(workflow_id=workflow, started_at=base)
    recent = _state(workflow_id=workflow, started_at=base + timedelta(seconds=10))
    foreign = _state(workflow_id=other, started_at=base + timedelta(seconds=20))
    await repo.save(old)
    await repo.save(foreign)
    await repo.save(recent)

    all_states = await repo.list()
    assert all_states == (foreign, recent, old)

    filtered = await repo.list(workflow_id=workflow)
    assert filtered == (recent, old)


async def test_execution_list_pages_after_newest_first_ordering(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    states = [_state(started_at=base + timedelta(seconds=i)) for i in range(3)]
    for state in states:
        await repo.save(state)
    newest_first = tuple(reversed(states))

    assert await repo.list(limit=2) == newest_first[:2]
    assert await repo.list(limit=2, offset=2) == newest_first[2:]
    assert await repo.list() == newest_first


async def test_set_parent_execution_id_stamps_the_column(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    parent = ExecutionId(uuid4())
    child = _state()
    await repo.save(child)

    await repo.set_parent_execution_id(child.execution_id, parent)

    assert (await repo.get(child.execution_id)).parent_execution_id == parent


async def test_set_parent_execution_id_does_not_clobber_a_later_save(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A full-row `save` after `set_parent_execution_id` must not erase it.

    Mirrors the real race: `SchedulerWorkflowInvoker` stamps the parent right
    after submitting, while the child's own executor may already be running
    and about to save its own progress -- a plain `ExecutionState` carries
    `parent_execution_id=None` by default, so a naive `_update` that wrote
    every field unconditionally would wipe the parent link back out.
    """
    repo = SqlExecutionRepository(session_factory)
    parent = ExecutionId(uuid4())
    child = _state(status=ExecutionStatus.PENDING)
    await repo.save(child)
    await repo.set_parent_execution_id(child.execution_id, parent)

    await repo.save(replace(child, status=ExecutionStatus.RUNNING))

    assert (await repo.get(child.execution_id)).parent_execution_id == parent


async def test_set_parent_execution_id_fails_for_an_unknown_execution(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    with pytest.raises(KeyError):
        await repo.set_parent_execution_id(ExecutionId(uuid4()), ExecutionId(uuid4()))


async def test_execution_list_filters_by_parent_execution_id(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    parent = ExecutionId(uuid4())
    base = datetime(2026, 1, 1, tzinfo=UTC)
    child = _state(started_at=base)
    other_child = _state(started_at=base + timedelta(seconds=5))
    unrelated = _state(started_at=base + timedelta(seconds=10))
    await repo.save(child)
    await repo.save(other_child)
    await repo.save(unrelated)
    await repo.set_parent_execution_id(child.execution_id, parent)
    await repo.set_parent_execution_id(other_child.execution_id, parent)

    children = await repo.list(parent_execution_id=parent)

    assert {state.execution_id for state in children} == {
        child.execution_id,
        other_child.execution_id,
    }


async def test_execution_error_roundtrips(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state(
        status=ExecutionStatus.FAILED,
        finished_at=datetime(2026, 1, 1, 2, 0, tzinfo=UTC),
        error=ExecutionError(
            kind=ErrorKind.RUNTIME,
            message="boom",
            node_id=NodeId("a"),
            attempt=2,
        ),
    )

    await repo.save(state)

    assert await repo.get(state.execution_id) == state


async def test_execution_repository_satisfies_scheduler(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    provider = SqlWorkflowRepository(session_factory)
    executions = SqlExecutionRepository(session_factory)
    node = Node(id=NodeId("a"), node_type="a", name="node a")
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=NoopRegistry(),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True

    (state,) = await executions.list()
    assert state.workflow_id == workflow.id
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.workflow_version == workflow.version
    assert state.workflow_snapshot["name"] == "wf"
    assert state.schedule_sequence > 0
    assert state.finished_at is not None
    assert state.error is None


async def test_execution_event_records_survive_repository_restart_and_remain_bounded(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    execution_id = ExecutionId(uuid4())
    records = [{"event_id": str(uuid4()), "kind": f"event.{index}"} for index in range(3)]
    first = SqlExecutionRepository(session_factory)
    for record in records:
        await first.append_event_record(execution_id, record, limit=2)

    restarted = SqlExecutionRepository(session_factory)
    history = await restarted.load_event_records(execution_id)

    assert history.records == tuple(records[1:])
    assert history.dropped == 1


async def test_prune_deletes_terminal_executions_past_before(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    old = _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(days=40))
    recent = _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(days=1))
    await repo.save(old)
    await repo.save(recent)

    deleted = await repo.prune(before=base - timedelta(days=30), keep_latest=None)

    assert deleted == 1
    remaining = {state.execution_id for state in await repo.list()}
    assert remaining == {recent.execution_id}


async def test_prune_keeps_only_keep_latest_newest_terminal_executions(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    states = [
        _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(hours=i))
        for i in range(5)
    ]
    for state in states:
        await repo.save(state)

    deleted = await repo.prune(before=None, keep_latest=2)

    assert deleted == 3
    remaining = {state.execution_id for state in await repo.list()}
    assert remaining == {states[0].execution_id, states[1].execution_id}


async def test_prune_never_deletes_in_flight_executions(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    running = _state(status=ExecutionStatus.RUNNING, started_at=base - timedelta(days=100))
    paused = _state(status=ExecutionStatus.PAUSED, started_at=base - timedelta(days=100))
    await repo.save(running)
    await repo.save(paused)

    deleted = await repo.prune(before=base, keep_latest=0)

    assert deleted == 0
    remaining = {state.execution_id for state in await repo.list()}
    assert remaining == {running.execution_id, paused.execution_id}


async def test_prune_cascades_event_history(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    state = _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(days=40))
    await repo.save(state)
    await repo.append_event_record(
        state.execution_id, {"event_id": str(uuid4()), "kind": "execution.succeeded"}, limit=10
    )

    deleted = await repo.prune(before=base - timedelta(days=30), keep_latest=None)

    assert deleted == 1
    with pytest.raises(KeyError):
        await repo.get(state.execution_id)
    history = await repo.load_event_records(state.execution_id)
    assert history.records == ()
