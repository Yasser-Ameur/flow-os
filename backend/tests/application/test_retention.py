"""Tests for the execution retention loop."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

from flowforge.application.retention import ExecutionRetention
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.infrastructure.repositories import InMemoryExecutionRepository


def _state(
    *, status: ExecutionStatus, started_at: datetime, workflow_id: WorkflowId | None = None
) -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=started_at,
    )


async def test_prune_deletes_terminal_executions_past_max_age() -> None:
    executions = InMemoryExecutionRepository()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    old = _state(status=ExecutionStatus.SUCCEEDED, started_at=now - timedelta(days=40))
    recent = _state(status=ExecutionStatus.SUCCEEDED, started_at=now - timedelta(days=1))
    await executions.save(old)
    await executions.save(recent)
    retention = ExecutionRetention(
        executions, max_age=timedelta(days=30), max_count=None, clock=lambda: now
    )

    deleted = await retention.prune()

    assert deleted == 1
    remaining = {state.execution_id for state in await executions.list()}
    assert remaining == {recent.execution_id}


async def test_prune_keeps_only_max_count_newest_terminal_executions() -> None:
    executions = InMemoryExecutionRepository()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    states = [
        _state(status=ExecutionStatus.SUCCEEDED, started_at=now - timedelta(hours=i))
        for i in range(5)
    ]
    for state in states:
        await executions.save(state)
    retention = ExecutionRetention(executions, max_age=None, max_count=2, clock=lambda: now)

    deleted = await retention.prune()

    assert deleted == 3
    remaining = {state.execution_id for state in await executions.list()}
    assert remaining == {states[0].execution_id, states[1].execution_id}


async def test_prune_never_deletes_in_flight_executions() -> None:
    executions = InMemoryExecutionRepository()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    running = _state(status=ExecutionStatus.RUNNING, started_at=now - timedelta(days=100))
    pending = _state(status=ExecutionStatus.PENDING, started_at=now - timedelta(days=100))
    paused = _state(status=ExecutionStatus.PAUSED, started_at=now - timedelta(days=100))
    for state in (running, pending, paused):
        await executions.save(state)
    retention = ExecutionRetention(
        executions, max_age=timedelta(days=1), max_count=0, clock=lambda: now
    )

    deleted = await retention.prune()

    assert deleted == 0
    remaining = {state.execution_id for state in await executions.list()}
    assert remaining == {running.execution_id, pending.execution_id, paused.execution_id}


async def test_disabled_bounds_prune_nothing() -> None:
    executions = InMemoryExecutionRepository()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    await executions.save(
        _state(status=ExecutionStatus.SUCCEEDED, started_at=now - timedelta(days=365))
    )
    retention = ExecutionRetention(executions, max_age=None, max_count=None, clock=lambda: now)

    deleted = await retention.prune()

    assert deleted == 0
