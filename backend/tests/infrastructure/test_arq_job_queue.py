"""Tests for the ARQ-backed job queue.

The queue runs against an in-memory fake Redis server so the tests exercise
the real ARQ storage layout and claim/ack/nack semantics without a broker.
The port contract mirrors ``tests/infrastructure/test_jobs.py`` for the
in-memory adapter.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import fakeredis.aioredis
import pytest
from arq.connections import ArqRedis

from flowforge.application.ports import Job
from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.persistence import SqlWorkflowRepository
from flowforge.infrastructure.queue_arq import ArqJobQueue
from flowforge.infrastructure.repositories import InMemoryExecutionRepository
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class _NoopRunner:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class NoopRegistry:
    def get(self, node_type: str) -> object:
        return _NoopRunner()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> list[object]:
        return [_NoopRunner()]


class FailingProvider:
    async def get(self, workflow_id: WorkflowId) -> Workflow:
        raise RuntimeError("provider down")


def _job(
    *,
    workflow_id: WorkflowId | None = None,
    execution_id: ExecutionId | None = None,
) -> Job:
    return Job(
        job_id=str(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        trigger="manual",
        payload={"x": 1},
        execution_id=execution_id,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


@pytest.fixture
async def queue() -> ArqJobQueue:
    fake = fakeredis.aioredis.FakeRedis()
    redis = ArqRedis(pool_or_conn=fake.connection_pool)
    yield ArqJobQueue(redis)
    await redis.aclose(close_connection_pool=True)


async def test_enqueue_and_claim_roundtrip(queue: ArqJobQueue) -> None:
    job = _job()

    await queue.enqueue(job)

    assert await queue.claim() == job


async def test_claim_empty_queue_returns_none(queue: ArqJobQueue) -> None:
    assert await queue.claim() is None


async def test_duplicate_enqueue_raises_value_error(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)

    with pytest.raises(ValueError, match="already enqueued"):
        await queue.enqueue(job)


async def test_ack_removes_job_permanently(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    claimed = await queue.claim()
    assert claimed is not None

    assert await queue.ack(claimed) is True

    assert await queue.claim() is None


async def test_ack_unknown_id_is_noop(queue: ArqJobQueue) -> None:
    assert await queue.ack(_job()) is False


async def test_nack_requeues_immediately(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    claimed = await queue.claim()
    assert claimed is not None

    assert await queue.nack(claimed) is True

    assert await queue.claim() == job


async def test_nack_unknown_id_is_noop(queue: ArqJobQueue) -> None:
    assert await queue.nack(_job()) is False


async def test_claimed_job_is_hidden_until_visibility_expires(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    assert await queue.claim(visibility_seconds=60) == job

    assert await queue.claim(visibility_seconds=60) is None

    await queue._redis.delete("arq:in-progress:" + job.job_id)

    assert await queue.claim(visibility_seconds=60) == job


async def test_claim_drops_job_that_expired_before_claim(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    await queue._redis.delete("arq:job:" + job.job_id)

    assert await queue.claim() is None
    assert await queue.claim() is None


async def test_claim_rejects_job_with_unexpected_payload(queue: ArqJobQueue) -> None:
    await queue._redis.enqueue_job("some.other.function", job="not a job", _job_id="foreign")

    with pytest.raises(ValueError, match="unexpected payload"):
        await queue.claim()


async def test_queue_satisfies_scheduler(
    queue: ArqJobQueue,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    provider = SqlWorkflowRepository(session_factory)
    executions = InMemoryExecutionRepository()
    node = Node(id=NodeId("a"), node_type="a", name="node a")
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=queue,
        provider=provider,
        registry=NoopRegistry(),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True
    assert await scheduler.run_one() is False

    (state,) = await executions.list()
    assert state.status is ExecutionStatus.SUCCEEDED


async def test_failed_job_is_nacked_and_reclaimable(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    scheduler = Scheduler(
        queue=queue,
        provider=FailingProvider(),
        registry=NoopRegistry(),
    )

    with pytest.raises(RuntimeError):
        await scheduler.run_one()

    assert await queue.claim() == job
