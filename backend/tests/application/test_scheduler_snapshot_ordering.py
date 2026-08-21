"""Lifecycle snapshots against the durable ordering mark.

The scheduler records a run's lifecycle separately from its progress: PENDING
when a job is accepted, FAILED when it cannot even be compiled or resumed.
Those snapshots are built fresh -- they describe status, not progress -- and so
they carry the default ``schedule_sequence`` of zero.

``schedule_sequence`` is the durable high-water mark of emitted event ordering,
and both execution repositories refuse a write that moves it backwards. That
guard is right: the mark is shared with the checkpoint store, and a resumed run
numbering after a mark that regressed re-emits ids already in the stream.

Put together, a lifecycle snapshot written against an execution that has any
event history at all is refused. The refusal lands inside the scheduler's own
failure path, *after* the job has been acknowledged, so the ValueError escapes
in place of the ``job.failed`` it was recording -- and ``run_one`` then
nack-and-raises, publishing ``job.lease_lost`` for a lease that was never lost.
The caller is told nothing, the execution stays RUNNING forever, and
``run_forever`` swallows the exception entirely.

Nothing here is concurrent: one worker, one job, no races.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import (
    KIND_JOB_FAILED,
    KIND_JOB_LEASE_LOST,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import ErrorKind, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryCheckpointStore,
    InMemoryExecutionRepository,
)
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

STORED_MARK = 6
"""Any non-zero history is enough; the defect needs no particular depth."""


class _Fast:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})


class _Registry:
    def get(self, node_type: str) -> object:
        return _Fast()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()


class _Provider:
    def __init__(self, workflow: Workflow | None) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        if self._workflow is None:
            raise KeyError(workflow_id)
        return self._workflow


def _workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="one",
        nodes=[Node(id=NodeId("only"), node_type="fast", name="only")],
        edges=[],
    )


def _state(execution_id: ExecutionId, workflow_id: WorkflowId, *, mark: int) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id,
        workflow_id=workflow_id,
        status=ExecutionStatus.RUNNING,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        schedule_sequence=mark,
    )


class _Recorder:
    def __init__(self, bus: EventBus) -> None:
        self.events: list[ExecutionEvent] = []
        bus.subscribe(self._handle)

    async def _handle(self, event: ExecutionEvent) -> None:
        self.events.append(event)

    @property
    def kinds(self) -> list[str]:
        return [event.kind for event in self.events]


async def _resume_rejected_by_version() -> tuple[Scheduler, _Recorder, ExecutionId, MemoryJobQueue]:
    """A resume of an execution whose workflow definition has since changed."""
    workflow_v1 = _workflow()
    workflow_v2 = workflow_v1.with_version(workflow_v1.version + 1)
    execution_id = ExecutionId(uuid4())
    executions = InMemoryExecutionRepository()
    checkpoints = InMemoryCheckpointStore()
    await executions.save(_state(execution_id, workflow_v2.id, mark=STORED_MARK))
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow_v1.version,
            state=_state(execution_id, workflow_v2.id, mark=STORED_MARK),
        )
    )
    bus = EventBus()
    recorder = _Recorder(bus)
    queue = MemoryJobQueue()
    scheduler = Scheduler(
        queue=queue,
        provider=_Provider(workflow_v2),
        registry=_Registry(),
        bus=bus,
        executions=executions,
        checkpoints=checkpoints,
    )
    await scheduler.submit(workflow_id=workflow_v2.id, resume_from=execution_id)
    return scheduler, recorder, execution_id, queue


async def test_a_rejected_resume_is_reported_as_a_failed_job() -> None:
    """The documented outcome of a resume that cannot be honoured.

    A checkpoint written for an older definition is a configuration error: the
    scheduler acknowledges the job, records the execution as FAILED and
    publishes ``job.failed``. All three depend on the snapshot write landing.
    """
    scheduler, recorder, _execution_id, _ = await _resume_rejected_by_version()

    assert await scheduler.run_one() is True

    assert KIND_JOB_FAILED in recorder.kinds, (
        "a resume that could not be honoured produced no job.failed; the "
        f"caller is never told why the run did not happen. saw {recorder.kinds}"
    )
    failed = next(event for event in recorder.events if event.kind == KIND_JOB_FAILED)
    assert failed.error is not None
    assert failed.error.kind is ErrorKind.CONFIGURATION


async def test_a_rejected_resume_does_not_claim_a_lease_was_lost() -> None:
    """``job.lease_lost`` means a duplicate run happened. Here none did.

    The event exists so an operator can see that a workflow ran twice.
    Publishing it for a job that failed a configuration check -- on a worker
    that held its lease the whole time -- makes the signal worthless.
    """
    scheduler, recorder, _, _ = await _resume_rejected_by_version()

    assert await scheduler.run_one() is True

    assert KIND_JOB_LEASE_LOST not in recorder.kinds, (
        "the worker reported losing a lease it never lost, because its own "
        f"failure path raised after acknowledging the job. saw {recorder.kinds}"
    )


async def test_a_rejected_resume_records_the_execution_as_failed() -> None:
    """The stored outcome must move off RUNNING, or the run is stuck forever."""
    scheduler, _, execution_id, _ = await _resume_rejected_by_version()
    executions = scheduler._executions
    assert executions is not None

    assert await scheduler.run_one() is True

    state = await executions.get(execution_id)
    assert state.status is ExecutionStatus.FAILED, (
        "a rejected resume left the execution RUNNING; nothing will ever move it"
    )
    assert state.schedule_sequence >= STORED_MARK, (
        "recording the failure moved the durable ordering mark backwards"
    )


async def test_a_rejected_resume_consumes_the_job() -> None:
    """A configuration failure is terminal: the job is acknowledged, not requeued."""
    scheduler, _, _, queue = await _resume_rejected_by_version()

    assert await scheduler.run_one() is True

    assert await queue.claim() is None, (
        "a job that failed a configuration check was returned to the queue and "
        "will fail the same way forever"
    )


async def test_an_unknown_workflow_on_a_resumed_execution_is_reported() -> None:
    """The sibling failure path, which shares the same snapshot write."""
    execution_id = ExecutionId(uuid4())
    workflow_id = WorkflowId(uuid4())
    executions = InMemoryExecutionRepository()
    await executions.save(_state(execution_id, workflow_id, mark=STORED_MARK))
    bus = EventBus()
    recorder = _Recorder(bus)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=_Provider(None),
        registry=_Registry(),
        bus=bus,
        executions=executions,
        checkpoints=InMemoryCheckpointStore(),
    )
    await scheduler.submit(workflow_id=workflow_id, resume_from=execution_id)

    assert await scheduler.run_one() is True

    assert KIND_JOB_FAILED in recorder.kinds, recorder.kinds
    assert (await executions.get(execution_id)).status is ExecutionStatus.FAILED
