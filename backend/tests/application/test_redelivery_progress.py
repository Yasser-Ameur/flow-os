"""A redelivered job has to be able to run.

At-least-once says a job whose execution outlives its visibility window is
handed to a second worker. The contract is that the work happens *again*, not
that the second attempt is doomed -- otherwise the guarantee is at-most-once
with extra steps, and the job cycles through the queue forever.

Two mechanisms stand between a redelivered job and progress, and neither is
wrong on its own.

The first is the ordering mark. A redelivered job does not resume: it runs the
execution from the beginning, so its executor numbers events from zero, while
the durable mark for that ``execution_id`` already stands wherever the first
worker left it. Every checkpoint the new owner writes is therefore a
regression, and the store refuses the first one -- before the run has done any
work at all.

The second is that the first worker is still running. It does not know it lost
anything, and it keeps checkpointing. Seeding the new owner above the mark is
not enough while a second writer keeps pushing that mark ahead of it: the mark
is monotone, so whichever writer is behind is refused, and being behind has
nothing to do with who owns the job. A stale worker with a higher sequence
number looks exactly like a legitimate one.

Ownership is what separates them, and it lives on the claim. Time is never
slept on: a window is made to elapse by moving the claim's deadline into the
past.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import (
    KIND_JOB_SUCCEEDED,
    EventBus,
    ExecutionEvent,
)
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


class _Gate:
    """A node that blocks until released, reporting when it was entered."""

    def __init__(self, *, open_now: bool = False) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if open_now:
            self.release.set()

    async def run(self, context: NodeContext) -> NodeResult:
        self.entered.set()
        await self.release.wait()
        return NodeResult.success({"ok": True})


class _Fast:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})


class _Registry:
    """First node always runs straight through; the second one is gated."""

    def __init__(self, gate: _Gate) -> None:
        self._gate = gate

    def get(self, node_type: str) -> object:
        return _Fast() if node_type == "fast" else self._gate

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

    def marks(self) -> list[int]:
        return [
            event.schedule_sequence for event in self.events if event.schedule_sequence is not None
        ]


def _workflow() -> Workflow:
    """Two nodes in sequence, so the first batch checkpoints before the second
    node can be held open."""
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="two step",
        nodes=[
            Node(id=NodeId("first"), node_type="fast", name="first"),
            Node(id=NodeId("second"), node_type="gated", name="second"),
        ],
        edges=[Edge(id=EdgeId("first-second"), source=NodeId("first"), target=NodeId("second"))],
    )


def _elapse_visibility(queue: MemoryJobQueue) -> None:
    """Move every live claim's deadline into the past."""
    past = datetime.now(UTC) - timedelta(seconds=1)
    queue._claims = {job_id: (job, past) for job_id, (job, _) in queue._claims.items()}


def _worker(
    queue: MemoryJobQueue,
    workflow: Workflow,
    gate: _Gate,
    checkpoints: InMemoryCheckpointStore,
    bus: EventBus,
    executions: InMemoryExecutionRepository | None = None,
) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate),
        bus=bus,
        checkpoints=checkpoints,
        executions=executions,
    )


async def test_a_redelivered_job_runs_to_completion() -> None:
    """The contract, stated as plainly as it can be.

    Worker A gets through its first batch, checkpoints, and is still inside the
    second node when its window elapses. Worker B takes the job over. B must be
    able to run it.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    gate_a = _Gate()
    worker_a = _worker(queue, workflow, gate_a, checkpoints, EventBus())
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)
    assert (await checkpoints.get(execution_id)).state.schedule_sequence > 0

    _elapse_visibility(queue)

    bus_b = EventBus()
    recorder_b = _Recorder(bus_b)
    worker_b = _worker(queue, workflow, _Gate(open_now=True), checkpoints, bus_b)

    assert await worker_b.run_one() is True, "the redelivered job was not claimable"
    assert KIND_JOB_SUCCEEDED in recorder_b.kinds, (
        "the worker that took the job over could not run it; the redelivery "
        f"contract is unsatisfiable. saw {recorder_b.kinds}"
    )
    assert await queue.claim() is None, (
        "the redelivered job went back onto the queue and will fail the same way forever"
    )

    gate_a.release.set()
    await asyncio.wait_for(run_a, timeout=2)


async def test_a_redelivered_run_numbers_after_the_durable_mark() -> None:
    """Ids the first delivery already used must not be handed out again.

    The mark exists so a consumer can order and de-duplicate the stream. A
    second delivery restarting from zero replays ids that are already in it.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    gate_a = _Gate()
    worker_a = _worker(queue, workflow, gate_a, checkpoints, EventBus())
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)
    mark = (await checkpoints.get(execution_id)).state.schedule_sequence

    _elapse_visibility(queue)
    bus_b = EventBus()
    recorder_b = _Recorder(bus_b)
    worker_b = _worker(queue, workflow, _Gate(open_now=True), checkpoints, bus_b)
    assert await worker_b.run_one() is True

    execution_marks = [value for value in recorder_b.marks() if value > 0]
    assert execution_marks, "the redelivered run published no ordering ids at all"
    assert min(execution_marks) > mark, (
        f"the redelivered run reused ordering ids at or below {mark}: {execution_marks}"
    )

    gate_a.release.set()
    await asyncio.wait_for(run_a, timeout=2)


async def test_a_stale_worker_stops_checkpointing_once_its_lease_is_gone() -> None:
    """A worker that lost the job may finish its own work, not own the record.

    It cannot be preempted -- its node is in someone else's hands -- so it runs
    on. What it must not do is keep writing the durable state of a run that is
    now somebody else's, which is the state a later resume restores from.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    gate_a = _Gate()
    worker_a = _worker(queue, workflow, gate_a, checkpoints, EventBus())
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)

    _elapse_visibility(queue)
    reclaimed = await queue.claim()
    assert reclaimed is not None
    mark_at_takeover = (await checkpoints.get(execution_id)).state.schedule_sequence

    # A now finishes its run: more events, more checkpoint attempts, all from a
    # worker that no longer owns anything.
    gate_a.release.set()
    await asyncio.wait_for(run_a, timeout=2)

    assert (await checkpoints.get(execution_id)).state.schedule_sequence == mark_at_takeover, (
        "a worker that had lost its lease kept writing the execution's durable "
        "checkpoint; the state a resume restores from is the stale worker's"
    )


async def test_a_live_stale_worker_does_not_block_the_new_owner() -> None:
    """The interaction, not either mechanism on its own.

    Worker A loses the job but keeps running, and its checkpoints keep pushing
    the ordering mark ahead. Worker B starts above the mark it saw, but A is
    still moving it. The mark is monotone, so whoever is behind is refused --
    and A is ahead purely because it started first. A higher sequence number is
    not a claim to the job.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    gate_a = _Gate()
    worker_a = _worker(queue, workflow, gate_a, checkpoints, EventBus(), executions)
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)

    _elapse_visibility(queue)

    gate_b = _Gate()
    bus_b = EventBus()
    recorder_b = _Recorder(bus_b)
    worker_b = _worker(queue, workflow, gate_b, checkpoints, bus_b, executions)
    run_b = asyncio.create_task(worker_b.run_one())
    await asyncio.wait_for(gate_b.entered.wait(), timeout=2)

    # A wakes up and races to the end while B is still mid-run.
    gate_a.release.set()
    await asyncio.wait_for(run_a, timeout=2)

    gate_b.release.set()
    assert await asyncio.wait_for(run_b, timeout=2) is True
    assert KIND_JOB_SUCCEEDED in recorder_b.kinds, (
        "the worker holding the claim was refused its own checkpoint because a "
        f"worker that had lost the job was further ahead. saw {recorder_b.kinds}"
    )
    assert (await executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED


async def test_the_owner_keeps_checkpointing_normally() -> None:
    """The negative control: fencing must not stop the worker that owns the job."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    worker = _worker(queue, workflow, _Gate(open_now=True), checkpoints, EventBus())
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await worker.run_one() is True

    stored = await checkpoints.get(execution_id)
    assert stored.state.schedule_sequence > 0
    assert stored.state.nodes[NodeId("second")].status.value == "succeeded"
