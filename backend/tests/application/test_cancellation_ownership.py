"""Who is allowed to cancel an execution.

Cancellation is addressed by ``execution_id``. That identifies *which run*,
never *whose claim of it*, and the queue is explicitly allowed to hand one run
to two workers: a job outliving its visibility window is delivered again. From
that moment two schedulers each hold a live executor for the same
``execution_id``, and only one of them owns the job.

An unfenced cancel therefore lands on whichever worker the request reached. It
reports success, stops a run whose side effects no longer matter, and leaves
the run that does matter untouched -- while the caller is told the execution
was cancelled. The failure is silent in both directions: nothing raises, and
the API answers 202.

These tests pin cancellation to the lease rather than to the identifier. Time
is never slept on: a visibility window is made to elapse by moving the claim's
deadline into the past, which is what its passing does.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import KIND_JOB_LEASE_LOST, EventBus, ExecutionEvent
from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import InMemoryExecutionRepository
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence


class _Gate:
    """A node that blocks until released, reporting when it was entered."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def run(self, context: NodeContext) -> NodeResult:
        self.entered.set()
        await self.release.wait()
        return NodeResult.success({"ok": True})


class _Registry:
    def __init__(self, runner: object) -> None:
        self._runner = runner

    def get(self, node_type: str) -> object:
        return self._runner

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


def _workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="gated",
        nodes=[Node(id=NodeId("only"), node_type="gated", name="only")],
        edges=[],
    )


def _elapse_visibility(queue: MemoryJobQueue) -> None:
    """Move every live claim's deadline into the past.

    Exactly what the passage of time does to a visibility window, done at a
    chosen instant so the interleave under test is the one that happens.
    """
    past = datetime.now(UTC) - timedelta(seconds=1)
    queue._claims = {job_id: (job, past) for job_id, (job, _) in queue._claims.items()}


def _scheduler(
    queue: MemoryJobQueue,
    workflow: Workflow,
    gate: _Gate,
    executions: InMemoryExecutionRepository | None = None,
) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate),
        bus=EventBus(),
        executions=executions,
    )


async def test_cancelling_a_running_execution_is_accepted() -> None:
    """The positive control: the owner cancels its own run."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    executions = InMemoryExecutionRepository()
    worker = _scheduler(queue, workflow, gate, executions)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(gate.entered.wait(), timeout=2)

    assert await worker.cancel(execution_id) is True
    assert await asyncio.wait_for(running, timeout=2) is True
    assert (await executions.get(execution_id)).status is ExecutionStatus.CANCELLED


async def test_a_worker_that_lost_its_lease_refuses_the_cancellation() -> None:
    """The core case.

    Worker A's window elapses mid-run and worker B takes the job over. A is
    still executing, still holds an executor for that ``execution_id``, and is
    the worker the cancel request reaches. Accepting it stops the run nobody is
    waiting on and tells the caller the execution was cancelled.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    executions = InMemoryExecutionRepository()
    worker_a = _scheduler(queue, workflow, gate, executions)
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate.entered.wait(), timeout=2)

    _elapse_visibility(queue)
    reclaimed = await queue.claim()
    assert reclaimed is not None, "the job must be reclaimable once the window elapses"

    assert await worker_a.cancel(execution_id) is False, (
        "a worker that no longer owns the job accepted a cancellation for it; "
        "the caller is told the execution was cancelled while the worker that "
        "actually owns it runs on"
    )

    gate.release.set()
    assert await asyncio.wait_for(running, timeout=2) is True


async def test_cancel_after_lease_expiry_is_refused_before_anyone_reclaims() -> None:
    """Losing the lease is enough; a second claim need not have happened.

    Once the window has elapsed the job belongs to whoever claims it next, so
    the run this worker is still executing is already not the authoritative one.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    worker = _scheduler(queue, workflow, gate)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(gate.entered.wait(), timeout=2)
    _elapse_visibility(queue)

    assert await worker.cancel(execution_id) is False

    gate.release.set()
    await asyncio.wait_for(running, timeout=2)


async def test_only_the_new_owner_can_cancel_after_a_reclaim() -> None:
    """The mirror image: the fence must not refuse the worker that does own it."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate_a = _Gate()
    gate_b = _Gate()
    executions = InMemoryExecutionRepository()
    worker_a = _scheduler(queue, workflow, gate_a, executions)
    worker_b = _scheduler(queue, workflow, gate_b, executions)
    execution_id = ExecutionId(uuid4())
    await worker_a.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)

    _elapse_visibility(queue)
    run_b = asyncio.create_task(worker_b.run_one())
    await asyncio.wait_for(gate_b.entered.wait(), timeout=2)

    assert await worker_a.cancel(execution_id) is False
    assert await worker_b.cancel(execution_id) is True, (
        "the worker holding the current lease was refused a cancellation of its own run"
    )

    assert await asyncio.wait_for(run_b, timeout=2) is True
    gate_a.release.set()
    await asyncio.wait_for(run_a, timeout=2)


async def test_cancel_before_the_job_is_claimed_is_refused() -> None:
    """Classification, not a defect: a queued job has no owner to cancel.

    Cancellation is cooperative and reaches a run through the worker executing
    it. Nothing owns a job that is still waiting to be claimed, so there is
    nobody to ask, and the caller is told so rather than being given a
    cancellation that quietly does nothing.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    worker = _scheduler(queue, workflow, _Gate())
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await worker.cancel(execution_id) is False
    assert await queue.claim() is not None, "the refused cancellation must not consume the job"


async def test_cancel_after_completion_is_refused() -> None:
    """A finished run has no executor left to signal."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    gate.release.set()
    worker = _scheduler(queue, workflow, gate)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await worker.run_one() is True

    assert await worker.cancel(execution_id) is False


async def test_repeated_cancellation_is_idempotent() -> None:
    """Asking twice while the run is still winding down is not an error."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    worker = _scheduler(queue, workflow, gate)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(gate.entered.wait(), timeout=2)

    assert await worker.cancel(execution_id) is True
    assert await worker.cancel(execution_id) is True

    assert await asyncio.wait_for(running, timeout=2) is True
    assert await worker.cancel(execution_id) is False


async def test_a_redelivery_to_the_same_worker_replaces_the_cancellable_run() -> None:
    """Two deliveries can land on one worker, and only one of them is current.

    The registry of cancellable runs is keyed by ``execution_id``, so the
    second delivery overwrites the first. Cancellation must reach the delivery
    that holds the lease, and the first run finishing must not deregister the
    second -- which would leave a live, owning run that can no longer be
    cancelled at all.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    first = _Gate()
    second = _Gate()
    gates = iter((first, second))

    class _Alternating:
        def get(self, node_type: str) -> object:
            return next(gates)

        def __contains__(self, node_type: object) -> bool:
            return True

        def list(self) -> Sequence[object]:
            return ()

    worker = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Alternating(),
        bus=EventBus(),
    )
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    run_one = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(first.entered.wait(), timeout=2)

    _elapse_visibility(queue)
    run_two = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(second.entered.wait(), timeout=2)

    # The stale delivery finishes first and must not take the live one's
    # registration with it.
    first.release.set()
    await asyncio.wait_for(run_one, timeout=2)

    assert await worker.cancel(execution_id) is True, (
        "a finished stale delivery deregistered the delivery that still owns "
        "the job; the live run can no longer be cancelled"
    )
    assert await asyncio.wait_for(run_two, timeout=2) is True


# --------------------------------------------------------------------------
# The moments around the end of a run, where "is it still cancellable?" is a
# question about a window of a few statements rather than about a lease.
# --------------------------------------------------------------------------


class _GatedExecutions(InMemoryExecutionRepository):
    """An execution store that can be held open on a chosen write.

    The scheduler saves the final snapshot after the executor returns and
    before it acknowledges the job. Holding that call open puts the test
    exactly in the window between "the run is over" and "the queue has been
    told", which is where several of the races on the list live.
    """

    def __init__(self, hold: ExecutionStatus) -> None:
        super().__init__()
        self._hold = hold
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def save(self, state: ExecutionState) -> None:
        if state.status is self._hold:
            self.reached.set()
            await self.release.wait()
        await super().save(state)


async def test_cancel_between_completion_and_acknowledgment_is_refused() -> None:
    """The run is over. There is nothing left to signal, and saying otherwise
    would report a cancellation that never happened."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    gate.release.set()
    executions = _GatedExecutions(ExecutionStatus.SUCCEEDED)
    worker = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate),
        bus=EventBus(),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(executions.reached.wait(), timeout=2)

    assert await worker.cancel(execution_id) is False
    assert await queue.owns(next(iter(queue._claims.values()))[0]) is True, (
        "the job is still claimed here; the refusal is about the run being over"
    )

    executions.release.set()
    assert await asyncio.wait_for(running, timeout=2) is True
    assert (await executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED


async def test_cancel_racing_a_refused_acknowledgment_is_refused() -> None:
    """Losing the lease and finishing at the same time is still not cancellable.

    The worker is about to discover its acknowledgment is refused. Both halves
    of the answer -- the run is over, and the claim is gone -- point the same
    way.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    gate.release.set()
    executions = _GatedExecutions(ExecutionStatus.SUCCEEDED)
    bus = EventBus()
    seen: list[str] = []

    async def record(event: ExecutionEvent) -> None:
        seen.append(event.kind)

    bus.subscribe(record)
    worker = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate),
        bus=bus,
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(executions.reached.wait(), timeout=2)
    _elapse_visibility(queue)  # the window runs out while the snapshot is held

    assert await worker.cancel(execution_id) is False

    executions.release.set()
    assert await asyncio.wait_for(running, timeout=2) is True
    assert KIND_JOB_LEASE_LOST in seen, f"the refused acknowledgment was not reported; saw {seen}"


async def test_cancel_racing_a_failing_run_is_refused_once_the_run_is_over() -> None:
    """The nack path: the executor raised, and the job is on its way back.

    ``run_one`` requeues the job after ``_run_job`` unwinds, so by the time
    anything could be cancelled the run has already been deregistered.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    executions = InMemoryExecutionRepository()
    bus = EventBus()

    class _Exploding:
        async def run(self, context: NodeContext) -> NodeResult:
            raise RuntimeError("node blew up")

    worker = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(_Exploding()),
        bus=bus,
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await worker.run_one() is True  # a node failure is a normal outcome
    assert await worker.cancel(execution_id) is False


async def test_cancelling_while_the_last_node_runs_still_cancels_the_run() -> None:
    """The other side: as long as the owner is executing, cancel means cancel.

    The work may well finish anyway -- cancellation is cooperative and is
    checked at boundaries -- but the run ends CANCELLED, which is the answer
    the caller asked for.
    """
    queue = MemoryJobQueue()
    workflow = _workflow()
    gate = _Gate()
    executions = InMemoryExecutionRepository()
    worker = _scheduler(queue, workflow, gate, executions)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=workflow.id, execution_id=execution_id)

    running = asyncio.create_task(worker.run_one())
    await asyncio.wait_for(gate.entered.wait(), timeout=2)

    assert await worker.cancel(execution_id) is True
    gate.release.set()  # the node completes despite the request

    assert await asyncio.wait_for(running, timeout=2) is True
    assert (await executions.get(execution_id)).status is ExecutionStatus.CANCELLED
