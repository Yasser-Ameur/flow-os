"""The recorded lifecycle of an execution, and who may move it.

``ExecutionState.transition`` validates every status change against a table:
``pending -> running | cancelled``, ``running -> paused | succeeded | failed |
cancelled``, ``paused -> running | cancelled``, and nothing at all out of a
terminal status. That table governs a state object held in one worker's
memory. It says nothing about the *stored* status, which is written by
``ExecutionRepository.save`` -- an upsert with no notion of a transition.

Two writers reach that store. The executor's own final state, and the
scheduler's lifecycle snapshots, which record PENDING when a job is accepted
and FAILED when one cannot be compiled or resumed. The second kind is written
for a job, not for a run, and it addresses the execution the job *names*. A
resume names an execution that already finished.

So a resume rejected for a changed workflow version -- one worker, no
concurrency, an ordinary 409-shaped configuration error -- rewrites the
recorded outcome of an execution that succeeded weeks ago. The job failed; the
execution did not.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.events import KIND_JOB_FAILED, EventBus, ExecutionEvent
from flowforge.application.scheduler import Scheduler
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.errors import InvalidTransitionError
from flowforge.domain.execution import ExecutionState, ExecutionStatus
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

TERMINAL = (ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED)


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
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


def _workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="one",
        nodes=[Node(id=NodeId("only"), node_type="fast", name="only")],
        edges=[],
    )


@pytest.mark.parametrize("status", TERMINAL)
def test_a_terminal_state_object_accepts_no_further_transition(
    status: ExecutionStatus,
) -> None:
    """The in-memory rule, as the control for what the store should agree with."""
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.RUNNING,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
    ).transition(status)

    for target in ExecutionStatus:
        with pytest.raises(InvalidTransitionError):
            state.transition(target)


async def _reject_a_resume_of(
    recorded: ExecutionStatus,
) -> tuple[InMemoryExecutionRepository, ExecutionId, list[ExecutionEvent]]:
    """Resume an execution in ``recorded`` status against a changed definition."""
    workflow_v1 = _workflow()
    workflow_v2 = workflow_v1.with_version(workflow_v1.version + 1)
    execution_id = ExecutionId(uuid4())
    finished = ExecutionState(
        execution_id=execution_id,
        workflow_id=workflow_v2.id,
        status=recorded,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        finished_at=datetime(2026, 1, 1, tzinfo=UTC),
        schedule_sequence=9,
    )
    executions = InMemoryExecutionRepository()
    await executions.save(finished)
    checkpoints = InMemoryCheckpointStore()
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow_v1.version,
            state=ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow_v2.id,
                status=ExecutionStatus.RUNNING,
                started_at=datetime(2026, 1, 1, tzinfo=UTC),
                schedule_sequence=9,
            ),
        )
    )
    bus = EventBus()
    seen: list[ExecutionEvent] = []

    async def record(event: ExecutionEvent) -> None:
        seen.append(event)

    bus.subscribe(record)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=_Provider(workflow_v2),
        registry=_Registry(),
        bus=bus,
        executions=executions,
        checkpoints=checkpoints,
    )
    await scheduler.submit(workflow_id=workflow_v2.id, resume_from=execution_id)
    assert await scheduler.run_one() is True
    return executions, execution_id, seen


@pytest.mark.parametrize("recorded", TERMINAL)
async def test_a_rejected_resume_does_not_rewrite_a_finished_execution(
    recorded: ExecutionStatus,
) -> None:
    """The job failed. The execution already ended, and ended differently."""
    executions, execution_id, _ = await _reject_a_resume_of(recorded)

    assert (await executions.get(execution_id)).status is recorded, (
        "a resume request that was refused before it ran anything rewrote the "
        f"recorded outcome of an execution that had already finished as {recorded.value}"
    )


async def test_a_rejected_resume_still_reports_the_failure() -> None:
    """Not rewriting history must not mean saying nothing."""
    _, _, seen = await _reject_a_resume_of(ExecutionStatus.SUCCEEDED)

    assert KIND_JOB_FAILED in [event.kind for event in seen], (
        f"the refusal was silent; saw {[event.kind for event in seen]}"
    )


async def test_submitting_over_a_finished_execution_leaves_its_outcome_alone() -> None:
    """The same rule at the other end of the lifecycle.

    ``submit`` records PENDING for the execution a job names. Naming one that
    has already finished is a caller mistake, and moving a terminal execution
    back to PENDING would make history disagree with itself.
    """
    workflow = _workflow()
    execution_id = ExecutionId(uuid4())
    executions = InMemoryExecutionRepository()
    await executions.save(
        ExecutionState(
            execution_id=execution_id,
            workflow_id=workflow.id,
            status=ExecutionStatus.SUCCEEDED,
            started_at=datetime(2026, 1, 1, tzinfo=UTC),
            finished_at=datetime(2026, 1, 1, tzinfo=UTC),
            schedule_sequence=4,
        )
    )
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=EventBus(),
        executions=executions,
    )

    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert (await executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED


async def test_a_fresh_execution_still_records_pending_then_its_outcome() -> None:
    """The negative control: the ordinary lifecycle is untouched."""
    workflow = _workflow()
    executions = InMemoryExecutionRepository()
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=EventBus(),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())

    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert (await executions.get(execution_id)).status is ExecutionStatus.PENDING

    assert await scheduler.run_one() is True
    assert (await executions.get(execution_id)).status is ExecutionStatus.SUCCEEDED
