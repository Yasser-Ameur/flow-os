"""The scheduler records how a run was started and what it ran with.

``ExecutionState.trigger``/``inputs`` answer "cron, webhook, manual or
resume?" and "what payload?" for a stored snapshot -- previously that
information lived only on the transient ``Job`` and was gone before the
snapshot was written.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionStatus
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
        return NodeResult.suspend()


class _Fast:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})


class _Registry:
    def get(self, node_type: str) -> object:
        return _Wait() if node_type == "wait" else _Fast()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


def _one_node_workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="one node",
        nodes=[Node(id=NodeId("a"), node_type="fast", name="a")],
        edges=[],
    )


def _pausable_workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="pausable",
        nodes=[
            Node(id=NodeId("wait"), node_type="wait", name="wait"),
            Node(id=NodeId("after"), node_type="fast", name="after"),
        ],
        edges=[Edge(id=EdgeId("wait-after"), source=NodeId("wait"), target=NodeId("after"))],
    )


def _scheduler(
    queue: MemoryJobQueue,
    workflow: Workflow,
    executions: InMemoryExecutionRepository,
    checkpoints: InMemoryCheckpointStore | None = None,
) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(),
        executions=executions,
        checkpoints=checkpoints,
    )


async def test_submit_records_trigger_and_payload_on_the_first_snapshot() -> None:
    """A cron-triggered submit is visible as such before the job even runs."""
    queue = MemoryJobQueue()
    workflow = _one_node_workflow()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, executions)
    execution_id = ExecutionId(uuid4())

    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"order_id": "o-1"},
        trigger="cron",
        execution_id=execution_id,
    )

    pending = await executions.get(execution_id)
    assert pending.status is ExecutionStatus.PENDING
    assert pending.trigger == "cron"
    assert pending.inputs == {"order_id": "o-1"}


async def test_the_final_snapshot_keeps_the_recorded_trigger_and_payload() -> None:
    queue = MemoryJobQueue()
    workflow = _one_node_workflow()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, executions)
    execution_id = ExecutionId(uuid4())

    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"order_id": "o-1"},
        trigger="cron",
        execution_id=execution_id,
    )
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    assert final.trigger == "cron"
    assert final.inputs == {"order_id": "o-1"}


async def test_resume_records_the_resume_trigger_but_keeps_original_inputs() -> None:
    """A resume's own payload answers a waiting node; it is not the run's inputs."""
    queue = MemoryJobQueue()
    workflow = _pausable_workflow()
    executions = InMemoryExecutionRepository()
    checkpoints = InMemoryCheckpointStore()
    scheduler = _scheduler(queue, workflow, executions, checkpoints)
    execution_id = ExecutionId(uuid4())

    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"customer": "acme"},
        trigger="webhook",
        execution_id=execution_id,
    )
    assert await scheduler.run_one() is True  # pauses at "wait"

    paused = await executions.get(execution_id)
    assert paused.trigger == "webhook"
    assert paused.inputs == {"customer": "acme"}

    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"decision": "approved"},
        trigger="resume",
        resume_from=execution_id,
    )
    assert await scheduler.run_one() is True

    resumed = await executions.get(execution_id)
    assert resumed.status is ExecutionStatus.SUCCEEDED
    assert resumed.trigger == "resume"
    assert resumed.inputs == {"customer": "acme"}, (
        "the resume payload (the waiting node's answer) must not replace the run's inputs"
    )
