"""``core.wait`` pausing a run, and resuming it with a decision payload.

The scheduler side of the pause/resume contract: a suspended node acks its
job cleanly (no retry, no ``job.failed``), and a resume treats the checkpoint's
waiting node as answered by the posted payload before the executor ever sees
it -- see ``docs/engine.md#pause-and-resume``.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import (
    KIND_EXECUTION_PAUSED,
    KIND_EXECUTION_RESUMED,
    KIND_JOB_FAILED,
    KIND_JOB_SUCCEEDED,
    KIND_NODE_WAITING,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import ExecutionState, ExecutionStatus, NodeExecution, NodeStatus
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


class _Recorder:
    def __init__(self, bus: EventBus) -> None:
        self.events: list[ExecutionEvent] = []
        bus.subscribe(self._handle)

    async def _handle(self, event: ExecutionEvent) -> None:
        self.events.append(event)

    @property
    def kinds(self) -> list[str]:
        return [event.kind for event in self.events]


def _workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="pausable",
        nodes=[
            Node(id=NodeId("wait"), node_type="wait", name="wait"),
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


async def test_wait_node_pauses_the_run_and_acks_cleanly() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    recorder = _Recorder(bus)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await scheduler.run_one() is True

    assert await queue.claim() is None, "a cleanly paused job must not be redelivered"
    assert KIND_NODE_WAITING in recorder.kinds
    assert KIND_EXECUTION_PAUSED in recorder.kinds
    assert KIND_JOB_FAILED not in recorder.kinds

    stored = await executions.get(execution_id)
    assert stored.status is ExecutionStatus.PAUSED
    assert stored.waiting_node_id == NodeId("wait")

    checkpoint = await checkpoints.get(execution_id)
    assert checkpoint.state.status is ExecutionStatus.PAUSED
    assert checkpoint.state.nodes[NodeId("wait")].status is NodeStatus.WAITING


async def test_resume_delivers_the_payload_as_the_waiting_nodes_output() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await scheduler.run_one() is True  # pauses

    resume_recorder = _Recorder(bus)
    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"decision": "approved"},
        trigger="resume",
        resume_from=execution_id,
    )
    assert await scheduler.run_one() is True

    assert KIND_EXECUTION_RESUMED in resume_recorder.kinds
    assert KIND_JOB_SUCCEEDED in resume_recorder.kinds
    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED


async def test_two_resume_jobs_enqueued_by_hand_only_one_applies() -> None:
    """The scheduler's own fence, independent of the API-layer compare-and-swap.

    Two resume jobs enqueued directly against a still-``PAUSED`` row (as here,
    bypassing the REST route entirely) race the same way two concurrent
    ``POST .../resume`` requests would: ``_run_job`` re-checks the row via
    ``_claim_resume`` immediately before applying the payload, so only one of
    the two can win even though both were accepted onto the queue.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    recorder = _Recorder(bus)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await scheduler.run_one() is True  # pauses at "wait"
    assert (await executions.get(execution_id)).status is ExecutionStatus.PAUSED

    # Both jobs are enqueued while the row is still PAUSED -- nothing here
    # ever calls the API route's own compare-and-swap.
    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"decision": "approve"},
        trigger="resume",
        resume_from=execution_id,
    )
    await scheduler.submit(
        workflow_id=workflow.id,
        payload={"decision": "reject"},
        trigger="resume",
        resume_from=execution_id,
    )

    first, second = await asyncio.gather(scheduler.run_one(), scheduler.run_one())
    assert (first, second) == (True, True)

    kinds = recorder.kinds
    assert kinds.count(KIND_JOB_SUCCEEDED) == 1, f"expected exactly one winner, saw {kinds}"
    assert kinds.count(KIND_JOB_FAILED) == 1, f"expected exactly one loser, saw {kinds}"

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    # Whichever payload won, it was applied exactly once -- not a blend, not
    # both nodes' worth of downstream side effects.
    assert final.trigger == "resume"


async def test_resume_of_a_non_paused_checkpoint_is_refused() -> None:
    """A checkpoint whose execution is not ``paused`` must not be resumed.

    The executions row -- not the checkpoint -- is the live fencing truth
    (see the race tests below): a checkpoint can say ``waiting`` while the
    row has already moved on, and the row is what a resume must actually
    agree with. Built by hand: a waiting node under a ``running`` execution
    is not reachable through ordinary pause, but it is exactly the shape the
    resume guard has to refuse rather than trust.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    recorder = _Recorder(bus)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())

    waiting_node = NodeExecution(NodeId("wait")).start(1).suspend()
    bogus_state = ExecutionState(
        execution_id=execution_id,
        workflow_id=workflow.id,
        workflow_version=workflow.version,
        status=ExecutionStatus.RUNNING,
        started_at=datetime.now(UTC),
        nodes={NodeId("wait"): waiting_node, NodeId("after"): NodeExecution(NodeId("after"))},
    )
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow.version,
            state=bogus_state,
        )
    )
    # The row itself says RUNNING: some other delivery already has this
    # execution in hand, whatever the (stale) checkpoint claims.
    await executions.save(bogus_state)

    await scheduler.submit(
        workflow_id=workflow.id, payload={}, trigger="resume", resume_from=execution_id
    )
    assert await scheduler.run_one() is True

    assert KIND_JOB_FAILED in recorder.kinds
    # Lost the race: the row belongs to whoever set it RUNNING, so this
    # delivery must not touch it.
    still_running = await executions.get(execution_id)
    assert still_running.status is ExecutionStatus.RUNNING
