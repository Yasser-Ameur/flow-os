"""Tests for the SQLAlchemy-backed workflow repository.

The port contract is the same as the in-memory adapter, so these tests mirror
``test_repositories.py`` while asserting value equality (the SQL adapter
rebuilds fresh domain objects instead of returning stored references).
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.persistence import SqlWorkflowRepository
from flowforge.infrastructure.repositories import InMemoryExecutionRepository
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


def _workflow(*, workflow_id: WorkflowId | None = None) -> Workflow:
    node = Node(
        id=NodeId("a"),
        node_type="a",
        name="node a",
        config={"limit": 3, "tags": ["x", "y"], "enabled": True},
        retry_policy=RetryPolicy(
            max_attempts=3,
            base_delay_seconds=2.0,
            backoff=BackoffStrategy.LINEAR,
        ),
        timeout_policy=TimeoutPolicy(timeout_seconds=30.0, hard_timeout_seconds=120.0),
    )
    return Workflow.create(
        workflow_id=workflow_id or WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
        description="a workflow",
        default_retry_policy=RetryPolicy(max_attempts=2),
        default_timeout_policy=TimeoutPolicy(timeout_seconds=15.0),
        webhook_secret="secret",
    )


def _two_node_workflow() -> Workflow:
    edge = Edge(
        id=EdgeId("e1"),
        source=NodeId("start"),
        target=NodeId("end"),
        condition="ctx.result.ok",
        data_key="out",
    )
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf2",
        nodes=[
            Node(id=NodeId("start"), node_type="a", name="start"),
            Node(id=NodeId("end"), node_type="a", name="end"),
        ],
        edges=[edge],
    )


async def test_workflow_save_and_get_roundtrip(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _workflow()

    await repo.save(workflow)

    assert await repo.get(workflow.id) == workflow


async def test_workflow_graph_with_edges_roundtrips(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _two_node_workflow()

    await repo.save(workflow)

    assert await repo.get(workflow.id) == workflow


async def test_workflow_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)

    with pytest.raises(KeyError):
        await repo.get(WorkflowId(uuid4()))


async def test_workflow_save_upserts_by_id(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _workflow()
    version_two = workflow.next_version()

    await repo.save(workflow)
    await repo.save(version_two)

    assert await repo.get(workflow.id) == version_two
    assert (await repo.list())[0].version == 2


async def test_workflow_list_returns_insertion_order(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    first = _workflow()
    second = _workflow()

    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


async def test_workflow_delete_removes_and_missing_raises(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _workflow()
    await repo.save(workflow)

    await repo.delete(workflow.id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(workflow.id)


async def test_workflow_repository_satisfies_scheduler_provider(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    provider = SqlWorkflowRepository(session_factory)
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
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
