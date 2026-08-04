"""Tests for the SQLAlchemy-backed execution repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality (the SQL adapter rebuilds fresh domain objects instead of returning
stored references). ``started_at``/``finished_at`` are normalised to UTC on
read because SQLite drops timezone information.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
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
) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id or ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=started_at or datetime.now(UTC),
        finished_at=finished_at,
        error=error,
    )


async def test_execution_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)
    state = _state()

    await repo.save(state)

    assert await repo.get(state.execution_id) == state


async def test_execution_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlExecutionRepository(session_factory)

    with pytest.raises(KeyError):
        await repo.get(ExecutionId(uuid4()))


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
    assert state.finished_at is not None
    assert state.error is None
