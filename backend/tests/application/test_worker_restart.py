"""What survives a worker process dying, and what must not.

A worker holds three things that only exist while it is running: the claim on
its job, the executor running it, and the registry entry that makes that run
cancellable. A process that dies loses all three at once, and a process that
starts has none of them. What it can find again is durable: the job, still
hidden behind a visibility window that is now counting down for nobody, and
the checkpoint frontier its predecessor left.

The property under attack is that recovery cannot hand back authority. A
restarted worker must have to *claim* the job like anyone else -- it may not
inherit the dead process's standing, and it may not act on a claim that
process was holding.

Each test builds a second ``Scheduler`` over the same queue and stores. That
is what a restart is from the engine's point of view: nothing in memory, the
same durable state underneath. Time is never slept on; a visibility window is
elapsed by moving the claim's deadline into the past.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.events import (
    KIND_EXECUTION_RESUMED,
    KIND_JOB_SUCCEEDED,
    KIND_NODE_STARTED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.ports import Job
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


class _Counting:
    """Records every node invocation so a repeat is visible."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def runner(self, node_id: str) -> object:
        calls = self.calls

        class _Node:
            async def run(self, context: NodeContext) -> NodeResult:
                calls.append(node_id)
                return NodeResult.success({"ok": True})

        return _Node()


class _Registry:
    def __init__(self, counting: _Counting) -> None:
        self._counting = counting

    def get(self, node_type: str) -> object:
        return self._counting.runner(node_type)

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
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="two step",
        nodes=[
            Node(id=NodeId("first"), node_type="first", name="first"),
            Node(id=NodeId("second"), node_type="second", name="second"),
        ],
        edges=[Edge(id=EdgeId("first-second"), source=NodeId("first"), target=NodeId("second"))],
    )


def _elapse_visibility(queue: MemoryJobQueue) -> None:
    past = datetime.now(UTC) - timedelta(seconds=1)
    queue._claims = {job_id: (job, past) for job_id, (job, _) in queue._claims.items()}


class _World:
    """The durable state two successive worker processes share."""

    def __init__(self) -> None:
        self.queue = MemoryJobQueue()
        self.checkpoints = InMemoryCheckpointStore()
        self.executions = InMemoryExecutionRepository()
        self.workflow = _workflow()

    def boot(self, counting: _Counting, bus: EventBus, *, checkpoints: object = None) -> Scheduler:
        """Start a worker process over the shared durable state."""
        return Scheduler(
            queue=self.queue,
            provider=_Provider(self.workflow),
            registry=_Registry(counting),
            bus=bus,
            checkpoints=checkpoints if checkpoints is not None else self.checkpoints,
            executions=self.executions,
        )


class _CrashAtSequence:
    """A :class:`CheckpointStore` wrapper simulating a worker crash.

    Raises once, from ``mark_sequence`` -- the durable ordering-mark write the
    executor makes right before publishing each event -- when the checkpoint's
    schedule sequence reaches ``target``. This is the sanctioned crash point:
    unlike a raising ``EventBus`` subscriber (isolated by design, so it no
    longer aborts the run it is watching), an exception here is the
    scheduler's own durable write failing, so it genuinely propagates out of
    the executor and the job the way a worker process dying would.
    """

    def __init__(self, inner: InMemoryCheckpointStore, *, target: int, message: str) -> None:
        self._inner = inner
        self._target = target
        self._message = message

    async def save(self, checkpoint: object) -> None:
        await self._inner.save(checkpoint)  # type: ignore[arg-type]

    async def mark_sequence(self, checkpoint: object) -> None:
        if checkpoint.state.schedule_sequence == self._target:  # type: ignore[attr-defined]
            raise RuntimeError(self._message)
        await self._inner.mark_sequence(checkpoint)  # type: ignore[arg-type]

    async def get(self, execution_id: ExecutionId) -> object:
        return await self._inner.get(execution_id)

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        return await self._inner.ordering_floor(execution_id)


async def _sequence_of_second_node_start(workflow: Workflow) -> int:
    """Run ``workflow`` once, disposably, to find where ``second`` starts.

    Event ordering depends on the graph shape (an edge adds a
    ``route.evaluated`` before its target's ``node.started``), so deriving it
    here beats hand-counting.
    """
    found: list[int] = []

    async def watch(event: ExecutionEvent) -> None:
        if not found and event.kind == KIND_NODE_STARTED and event.node_id == NodeId("second"):
            found.append(event.schedule_sequence)

    bus = EventBus()
    bus.subscribe(watch)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=_Provider(workflow),
        registry=_Registry(_Counting()),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)
    await scheduler.run_one()
    (sequence,) = found
    return sequence


async def _crash_after_the_first_node(world: _World, counting: _Counting) -> ExecutionId:
    """Run a worker that dies between the two nodes, leaving a frontier."""
    crash_sequence = await _sequence_of_second_node_start(world.workflow)
    worker = world.boot(
        counting,
        EventBus(),
        checkpoints=_CrashAtSequence(
            world.checkpoints, target=crash_sequence, message="worker process died"
        ),
    )
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=world.workflow.id, execution_id=execution_id)

    with pytest.raises(RuntimeError, match="died"):
        await worker.run_one()
    return execution_id


async def test_a_restarted_worker_resumes_from_the_frontier_it_finds() -> None:
    """The work already done is not done again; the rest is.

    The crashed job is taken off the queue first, so what is measured is the
    resume and not the redelivery -- those answer different questions and the
    next test asks the other one.
    """
    world = _World()
    counting = _Counting()
    execution_id = await _crash_after_the_first_node(world, counting)
    assert counting.calls == ["first"]
    abandoned = await world.queue.claim()
    assert abandoned is not None
    assert await world.queue.ack(abandoned) is True

    # The process is gone. A new one starts and resumes the execution.
    restarted = world.boot(counting, EventBus())
    await restarted.submit(workflow_id=world.workflow.id, resume_from=execution_id)
    assert await restarted.run_one() is True

    assert counting.calls == ["first", "second"], (
        f"a node that had already succeeded ran again on resume: {counting.calls}"
    )
    assert (await world.executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED


async def test_the_crashed_job_itself_is_redelivered_and_starts_over() -> None:
    """The other half, and the reason the two are not the same.

    A crash requeues the *job*, and a job that is not a resume runs its
    execution from the beginning. Repeating work is the at-least-once contract;
    node idempotency is what makes it safe. What matters here is that the
    redelivered job can still finish.
    """
    world = _World()
    counting = _Counting()
    execution_id = await _crash_after_the_first_node(world, counting)

    restarted = world.boot(counting, EventBus())
    assert await restarted.run_one() is True

    assert counting.calls == ["first", "first", "second"], (
        f"the redelivered job did not re-run the execution from the start: {counting.calls}"
    )
    assert (await world.executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED
    assert await world.queue.claim() is None


async def test_a_restarted_worker_does_not_reuse_the_ordering_ids_of_the_dead_one() -> None:
    """The mark is durable precisely so a restart numbers after it."""
    world = _World()
    counting = _Counting()
    execution_id = await _crash_after_the_first_node(world, counting)
    mark = (await world.checkpoints.get(execution_id)).state.schedule_sequence
    assert mark > 0

    bus = EventBus()
    recorder = _Recorder(bus)
    restarted = world.boot(counting, bus)
    await restarted.submit(workflow_id=world.workflow.id, resume_from=execution_id)
    while await restarted.run_one():
        pass

    assert KIND_EXECUTION_RESUMED in recorder.kinds
    reused = [value for value in recorder.marks() if value <= mark]
    assert reused == [], (
        f"a restarted worker re-emitted ordering ids at or below the durable mark {mark}: {reused}"
    )


async def test_a_restarted_worker_cannot_act_on_the_dead_process_claim() -> None:
    """Recovery must not hand back authority that died with the process.

    The claim the previous process held is an object it no longer exists to
    present. Anything a restarted worker could do with it -- acknowledge it,
    requeue it, checkpoint under it -- would be acting on somebody else's
    standing.
    """
    world = _World()
    counting = _Counting()
    await world.boot(counting, EventBus()).submit(
        workflow_id=world.workflow.id, execution_id=ExecutionId(uuid4())
    )
    dead_claim = await world.queue.claim()
    assert dead_claim is not None

    # The holder dies; its window runs out; a new process starts.
    _elapse_visibility(world.queue)
    restarted = world.boot(counting, EventBus())

    assert await world.queue.owns(dead_claim) is False
    assert await world.queue.ack(dead_claim) is False
    assert await world.queue.nack(dead_claim) is False
    assert await restarted.run_one() is True, "the abandoned job must be claimable again"


async def test_a_restarted_worker_cannot_cancel_a_run_it_did_not_claim() -> None:
    """Cancellation reaches a run through the worker executing it.

    A process that has just started is executing nothing, so it has nothing to
    cancel -- and must say so rather than reporting a cancellation that never
    happened.
    """
    world = _World()
    counting = _Counting()
    execution_id = ExecutionId(uuid4())
    await world.boot(counting, EventBus()).submit(
        workflow_id=world.workflow.id, execution_id=execution_id
    )
    claimed = await world.queue.claim()
    assert claimed is not None

    restarted = world.boot(counting, EventBus())

    assert await restarted.cancel(execution_id) is False


async def test_a_crash_before_the_acknowledgment_redelivers_the_job() -> None:
    """At-least-once, at its sharpest: the run finished and nobody heard.

    The work is repeated, which is the contract. What must not happen is the
    job disappearing, or the second run being unable to proceed.
    """
    world = _World()
    counting = _Counting()
    bus = EventBus()
    recorder = _Recorder(bus)
    worker = world.boot(counting, bus)
    execution_id = ExecutionId(uuid4())
    await worker.submit(workflow_id=world.workflow.id, execution_id=execution_id)

    claimed = await world.queue.claim()
    assert claimed is not None
    # The run completed; the process died before its ack landed.
    _elapse_visibility(world.queue)

    restarted = world.boot(counting, bus)
    assert await restarted.run_one() is True
    assert KIND_JOB_SUCCEEDED in recorder.kinds
    assert await world.queue.claim() is None


async def test_a_crash_after_the_acknowledgment_does_not_redeliver() -> None:
    """The other side of the same window: an acked job is finished."""
    world = _World()
    counting = _Counting()
    worker = world.boot(counting, EventBus())
    await worker.submit(workflow_id=world.workflow.id, execution_id=ExecutionId(uuid4()))
    assert await worker.run_one() is True

    restarted = world.boot(counting, EventBus())

    assert await restarted.run_one() is False, "an acknowledged job came back after a restart"


async def test_a_restart_before_the_window_elapses_finds_nothing_to_do() -> None:
    """A live claim stays hidden even though its holder is gone.

    Bounded duplication is the point of the window: the job is not handed out
    again the instant a worker disappears, only once its lease runs out.
    """
    world = _World()
    counting = _Counting()
    await world.boot(counting, EventBus()).submit(
        workflow_id=world.workflow.id, execution_id=ExecutionId(uuid4())
    )
    assert await world.queue.claim() is not None

    restarted = world.boot(counting, EventBus())

    assert await restarted.run_one() is False


async def test_a_restart_cannot_take_over_a_job_another_worker_reclaimed() -> None:
    """Recovery competes for the job; it does not outrank the current holder."""
    world = _World()
    counting = _Counting()
    await world.boot(counting, EventBus()).submit(
        workflow_id=world.workflow.id, execution_id=ExecutionId(uuid4())
    )
    dead_claim = await world.queue.claim()
    assert dead_claim is not None
    _elapse_visibility(world.queue)
    live_claim = await world.queue.claim()  # another worker reclaimed it
    assert live_claim is not None
    assert live_claim.lease != dead_claim.lease

    restarted = world.boot(counting, EventBus())

    assert await restarted.run_one() is False, "a restart claimed a job somebody else holds"
    assert await world.queue.owns(live_claim) is True


async def test_a_job_carrying_no_lease_owns_nothing() -> None:
    """The shape a restarted process could rebuild from durable data alone.

    Everything about a job survives a restart except which delivery of it you
    were holding, and that is the only part that confers anything.
    """
    world = _World()
    job = Job(job_id=str(uuid4()), workflow_id=world.workflow.id)
    await world.queue.enqueue(job)
    claimed = await world.queue.claim()
    assert claimed is not None
    assert claimed == job, "a claim is the same work, differently held"

    assert await world.queue.owns(job) is False
    assert await world.queue.ack(job) is False
    assert await world.queue.owns(claimed) is True


async def test_two_restarts_do_not_both_recover_the_same_job() -> None:
    """The obvious way recovery could duplicate: everyone recovering at once."""
    world = _World()
    counting = _Counting()
    await world.boot(counting, EventBus()).submit(
        workflow_id=world.workflow.id, execution_id=ExecutionId(uuid4())
    )
    assert await world.queue.claim() is not None
    _elapse_visibility(world.queue)

    first = world.boot(counting, EventBus())
    second = world.boot(counting, EventBus())
    results = await asyncio.gather(first.run_one(), second.run_one())

    assert sorted(results) == [False, True], (
        f"two recovering workers both claimed one job: {results}"
    )
