"""Tests for the in-memory repository adapters."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping


class Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class StubRegistry:
    """Registry mapping node types to scripted behaviours."""

    def __init__(self, runners: Mapping[str, object]) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else Runner(behavior)
            for node_type, behavior in runners.items()
        }

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners


def _workflow(*, workflow_id: WorkflowId | None = None) -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="node a")
    return Workflow.create(
        workflow_id=workflow_id or WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


def _state(
    *,
    execution_id: ExecutionId | None = None,
    workflow_id: WorkflowId | None = None,
    status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    started_at: datetime | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id or ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=started_at or datetime.now(UTC),
    )


async def test_workflow_save_and_get_roundtrip() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()

    await repo.save(workflow)

    assert await repo.get(workflow.id) is workflow


async def test_workflow_get_missing_raises_key_error() -> None:
    repo = InMemoryWorkflowRepository()

    with pytest.raises(KeyError):
        await repo.get(WorkflowId(uuid4()))


async def test_workflow_save_upserts_by_id() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()
    version_two = workflow.next_version()

    await repo.save(workflow)
    await repo.save(version_two)

    assert await repo.get(workflow.id) is version_two
    assert (await repo.list())[0].version == 2


async def test_workflow_list_returns_insertion_order() -> None:
    repo = InMemoryWorkflowRepository()
    first = _workflow()
    second = _workflow()

    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


async def test_workflow_delete_removes_and_missing_raises() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()
    await repo.save(workflow)

    await repo.delete(workflow.id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(workflow.id)


async def test_workflow_repository_satisfies_scheduler_provider() -> None:
    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True

    (state,) = await executions.list()
    assert state.workflow_id == workflow.id
    assert state.status is ExecutionStatus.SUCCEEDED


async def test_execution_save_and_get_roundtrip() -> None:
    repo = InMemoryExecutionRepository()
    state = _state()

    await repo.save(state)

    assert await repo.get(state.execution_id) is state


async def test_execution_get_missing_raises_key_error() -> None:
    repo = InMemoryExecutionRepository()

    with pytest.raises(KeyError):
        await repo.get(ExecutionId(uuid4()))


async def test_execution_save_replaces_snapshot() -> None:
    repo = InMemoryExecutionRepository()
    running = _state(status=ExecutionStatus.RUNNING)
    finished = _state(
        execution_id=running.execution_id,
        workflow_id=running.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
    )

    await repo.save(running)
    await repo.save(finished)

    assert await repo.get(running.execution_id) is finished


async def test_execution_list_is_newest_first_and_filters_by_workflow() -> None:
    repo = InMemoryExecutionRepository()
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


async def test_scheduler_records_successful_execution() -> None:
    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    await scheduler.run_one()

    (state,) = await executions.list()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.finished_at is not None


async def test_scheduler_records_failed_execution() -> None:
    async def fail(context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": fail}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    await scheduler.run_one()

    (state,) = await executions.list()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert "boom" in state.error.message
