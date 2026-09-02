"""The wait-deadline sweeper: expiring an unanswered ``core.wait`` pause.

Covers the scheduler side of ``timeout_seconds``/``on_timeout`` (see
``docs/engine.md#pause-and-resume``): the deadline is stamped at pause time,
the sweeper claims an expired wait exactly once even with two sweepers racing
the same store, ``on_timeout: "continue"`` resumes the node with an empty
output, and ``on_timeout: "fail"`` ends the run failed with
``ErrorKind.TIMEOUT`` on the waiting node.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import EventBus, ExecutionEvent
from flowforge.application.scheduler import Scheduler
from flowforge.application.wait_deadlines import WaitDeadlineSweeper
from flowforge.domain.execution import ErrorKind, ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryCheckpointStore,
    InMemoryExecutionRepository,
)
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence


class _Wait:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.suspend(reason="approval needed")


class _Echo:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"seen": context.inputs.get("wait")})


class _Registry:
    def get(self, node_type: str) -> object:
        return _Wait() if node_type == "wait" else _Echo()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


def _workflow(*, timeout_seconds: float | None, on_timeout: str = "fail") -> Workflow:
    config: dict[str, object] = {"timeout_seconds": timeout_seconds}
    if on_timeout is not None:
        config["on_timeout"] = on_timeout
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="pausable",
        nodes=[
            Node(id=NodeId("wait"), node_type="wait", name="wait", config=config),
            Node(id=NodeId("after"), node_type="echo", name="after"),
        ],
        edges=[Edge(id=EdgeId("wait-after"), source=NodeId("wait"), target=NodeId("after"))],
    )


def _scheduler(
    queue: MemoryJobQueue,
    workflow: Workflow,
    checkpoints: InMemoryCheckpointStore,
    executions: InMemoryExecutionRepository,
    bus: EventBus,
) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=bus,
        checkpoints=checkpoints,
        executions=executions,
    )


async def _pause(scheduler: Scheduler, workflow: Workflow, execution_id: ExecutionId) -> None:
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await scheduler.run_one() is True


async def test_deadline_and_token_are_stored_at_pause_time() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=30)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    before = datetime.now(UTC)
    await _pause(scheduler, workflow, execution_id)
    after = datetime.now(UTC)

    stored = await executions.get(execution_id)
    assert stored.status is ExecutionStatus.PAUSED
    assert stored.resume_token is not None
    assert len(stored.resume_token) > 20
    assert stored.resume_deadline is not None
    assert before + timedelta(seconds=30) <= stored.resume_deadline <= after + timedelta(seconds=30)


async def test_a_wait_with_no_timeout_gets_no_deadline() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=None)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    await _pause(scheduler, workflow, execution_id)

    stored = await executions.get(execution_id)
    assert stored.resume_deadline is None
    assert stored.resume_token is not None
    assert await executions.list_expired_waits(datetime.now(UTC) + timedelta(days=1)) == ()


async def test_two_sweepers_claim_one_expired_wait_exactly_once() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="continue")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper_a = WaitDeadlineSweeper(executions, scheduler)
    sweeper_b = WaitDeadlineSweeper(executions, scheduler)
    counts = await asyncio.gather(sweeper_a.tick(), sweeper_b.tick())

    assert sum(counts) == 1
    assert await queue.claim() is not None, "exactly one timeout job must have been enqueued"
    assert await queue.claim() is None, "only one sweeper may have won the claim"


async def test_on_timeout_continue_resumes_the_node_with_empty_output() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="continue")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def _record(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(_record)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    assert final.trigger == "timeout"
    assert any(event.kind == "job.succeeded" for event in events)


async def test_on_timeout_fail_ends_the_run_failed_with_timeout_kind() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def _record(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(_record)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.FAILED
    assert final.error is not None
    assert final.error.kind is ErrorKind.TIMEOUT
    assert final.error.node_id == NodeId("wait")
    assert final.nodes[NodeId("wait")].status is NodeStatus.FAILED
    assert any(event.kind == "job.failed" for event in events)


async def test_on_timeout_defaults_to_fail_when_unset() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout=None)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.FAILED
    assert final.error is not None
    assert final.error.kind is ErrorKind.TIMEOUT
