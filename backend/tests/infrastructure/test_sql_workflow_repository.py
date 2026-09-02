"""Tests for the SQLAlchemy-backed workflow repository.

The port contract is the same as the in-memory adapter, so these tests mirror
``test_repositories.py`` while asserting value equality (the SQL adapter
rebuilds fresh domain objects instead of returning stored references).
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from sqlalchemy import select

from flowforge.application.scheduler import Scheduler
from flowforge.domain.errors import WorkflowVersionMismatchError
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, LoopExhaustion, LoopPolicy, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.models import WorkflowRow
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


async def test_workflow_error_workflow_id_roundtrips(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    handler = _workflow()
    await repo.save(handler)
    main = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="main",
        nodes=[Node(id=NodeId("a"), node_type="a", name="a")],
        edges=[],
        error_workflow_id=handler.id,
    )

    await repo.save(main)

    restored = await repo.get(main.id)
    assert restored.error_workflow_id == handler.id
    assert restored == main


async def test_workflow_without_error_workflow_id_roundtrips_as_none(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _workflow()

    await repo.save(workflow)

    assert (await repo.get(workflow.id)).error_workflow_id is None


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


async def test_workflow_save_compare_and_swap_rejects_stale_version(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflow = _workflow()
    await repo.save(workflow)
    winner = workflow.next_version()
    await repo.save(winner, expected_version=1)

    with pytest.raises(WorkflowVersionMismatchError) as excinfo:
        await repo.save(workflow.with_version(3), expected_version=1)

    assert excinfo.value.expected_version == 1
    assert excinfo.value.actual_version == 2
    assert await repo.get(workflow.id) == winner


async def test_workflow_list_returns_insertion_order(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    first = _workflow()
    second = _workflow()

    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


async def test_workflow_list_pages_with_limit_and_offset(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlWorkflowRepository(session_factory)
    workflows = [_workflow() for _ in range(3)]
    for workflow in workflows:
        await repo.save(workflow)

    assert await repo.list(limit=2) == (workflows[0], workflows[1])
    assert await repo.list(limit=2, offset=2) == (workflows[2],)
    assert await repo.list() == tuple(workflows)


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


async def test_loop_exhaustion_policy_survives_the_database(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A loop declared to fail on non-convergence must not silently reload
    as one that continues; the stored graph is JSON, so an unmapped field
    degrades into the permissive default without any error."""
    repo = SqlWorkflowRepository(session_factory)
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="loop",
        nodes=[
            Node(id=NodeId("a"), node_type="noop", name="a"),
            Node(id=NodeId("b"), node_type="noop", name="b"),
        ],
        edges=[
            Edge(id=EdgeId("a-b"), source=NodeId("a"), target=NodeId("b")),
            Edge(
                id=EdgeId("b-a"),
                source=NodeId("b"),
                target=NodeId("a"),
                loop=LoopPolicy(max_iterations=5, on_exhaustion=LoopExhaustion.FAIL),
            ),
        ],
    )

    await repo.save(workflow)
    loaded = await repo.get(workflow.id)

    assert loaded == workflow
    loop_edge = next(edge for edge in loaded.edges if edge.loop is not None)
    assert loop_edge.loop is not None
    assert loop_edge.loop.on_exhaustion is LoopExhaustion.FAIL


async def test_execution_budget_survives_the_database(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A declared wall-clock budget must reload as a budget, not as unbounded."""
    repo = SqlWorkflowRepository(session_factory)
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="budgeted",
        nodes=[Node(id=NodeId("a"), node_type="noop", name="a")],
        edges=[],
        max_duration_seconds=12.5,
    )

    await repo.save(workflow)
    loaded = await repo.get(workflow.id)

    assert loaded == workflow
    assert loaded.max_duration_seconds == 12.5


async def test_workflow_stored_before_these_fields_existed_still_loads(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Graphs written by an older build carry neither field and must load
    with the historical behaviour rather than failing."""
    repo = SqlWorkflowRepository(session_factory)
    workflow = _two_node_workflow()
    await repo.save(workflow)

    async with session_factory() as session:
        # `seq` is the primary key, so the workflow id needs an explicit filter.
        row = (
            await session.execute(select(WorkflowRow).where(WorkflowRow.id == workflow.id))
        ).scalar_one()
        graph = dict(row.graph)
        graph.pop("max_duration_seconds", None)
        for edge in graph["edges"]:
            if edge.get("loop"):
                edge["loop"].pop("on_exhaustion", None)
        row.graph = graph
        await session.commit()

    loaded = await repo.get(workflow.id)
    assert loaded.max_duration_seconds is None
