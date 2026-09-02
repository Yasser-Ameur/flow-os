"""Tests for automatic error-workflow dispatch on execution failure."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.error_workflows import ErrorWorkflowTrigger
from flowforge.application.events import KIND_EXECUTION_FAILED, ExecutionEvent
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    import pytest


class RecordingScheduler:
    """Stub scheduler recording every submitted job."""

    def __init__(self) -> None:
        self.submissions: list[dict[str, object]] = []

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: object | None = None,
        resume_from: object | None = None,
    ) -> str:
        self.submissions.append(
            {"workflow_id": workflow_id, "payload": dict(payload or {}), "trigger": trigger}
        )
        return str(uuid4())


def _workflow(*, error_workflow_id: WorkflowId | None = None, name: str = "main") -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name=name,
        nodes=[Node(id=NodeId("a"), node_type="core.noop", name="start")],
        edges=[],
        error_workflow_id=error_workflow_id,
    )


async def _record(
    executions: InMemoryExecutionRepository,
    execution_id: ExecutionId,
    workflow_id: WorkflowId,
    trigger: str,
) -> None:
    await executions.save(
        ExecutionState(
            execution_id=execution_id,
            workflow_id=workflow_id,
            status=ExecutionStatus.FAILED,
            started_at=datetime.now(UTC),
            trigger=trigger,
        )
    )


async def test_failure_submits_the_error_workflow_with_documented_payload() -> None:
    workflows = InMemoryWorkflowRepository()
    handler = _workflow(name="handler")
    await workflows.save(handler)
    main = _workflow(error_workflow_id=handler.id)
    await workflows.save(main)
    executions = InMemoryExecutionRepository()
    execution_id = ExecutionId(uuid4())
    await _record(executions, execution_id, main.id, "manual")
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler, executions)  # type: ignore[arg-type]

    event = ExecutionEvent(
        kind=KIND_EXECUTION_FAILED,
        execution_id=execution_id,
        workflow_id=main.id,
        node_id=NodeId("a"),
        error=ExecutionError(kind=ErrorKind.RUNTIME, message="boom"),
    )
    await trigger.handle(event)

    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["workflow_id"] == handler.id
    assert submission["trigger"] == "error"
    assert submission["payload"] == {
        "failed_execution_id": str(execution_id),
        "failed_workflow_id": str(main.id),
        "failed_workflow_name": "main",
        "node_id": "a",
        "error": {"kind": "runtime", "message": "boom"},
    }


async def test_no_error_workflow_id_does_nothing() -> None:
    workflows = InMemoryWorkflowRepository()
    main = _workflow()
    await workflows.save(main)
    executions = InMemoryExecutionRepository()
    execution_id = ExecutionId(uuid4())
    await _record(executions, execution_id, main.id, "manual")
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler, executions)  # type: ignore[arg-type]

    await trigger.handle(
        ExecutionEvent(kind=KIND_EXECUTION_FAILED, execution_id=execution_id, workflow_id=main.id)
    )

    assert scheduler.submissions == []


async def test_a_failed_error_run_does_not_trigger_again() -> None:
    """Recursion guard: a run whose own trigger was 'error' never re-fires."""
    workflows = InMemoryWorkflowRepository()
    handler = _workflow(name="handler")
    await workflows.save(handler)
    main = _workflow(error_workflow_id=handler.id)
    await workflows.save(main)
    executions = InMemoryExecutionRepository()
    execution_id = ExecutionId(uuid4())
    # This execution of `main` was itself started as an error handler.
    await _record(executions, execution_id, main.id, "error")
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler, executions)  # type: ignore[arg-type]

    await trigger.handle(
        ExecutionEvent(kind=KIND_EXECUTION_FAILED, execution_id=execution_id, workflow_id=main.id)
    )

    assert scheduler.submissions == []


async def test_missing_error_workflow_logs_warning_and_returns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    workflows = InMemoryWorkflowRepository()
    missing_id = WorkflowId(uuid4())
    main = _workflow(error_workflow_id=missing_id)
    await workflows.save(main)
    executions = InMemoryExecutionRepository()
    execution_id = ExecutionId(uuid4())
    await _record(executions, execution_id, main.id, "manual")
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler, executions)  # type: ignore[arg-type]

    with caplog.at_level("WARNING", logger="flowforge.application.error_workflows"):
        await trigger.handle(
            ExecutionEvent(
                kind=KIND_EXECUTION_FAILED, execution_id=execution_id, workflow_id=main.id
            )
        )

    assert scheduler.submissions == []
    assert str(missing_id) in caplog.text


async def test_unknown_failed_workflow_does_nothing() -> None:
    """The workflow named by the event no longer exists (e.g. deleted)."""
    workflows = InMemoryWorkflowRepository()
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler)

    await trigger.handle(
        ExecutionEvent(
            kind=KIND_EXECUTION_FAILED,
            execution_id=ExecutionId(uuid4()),
            workflow_id=WorkflowId(uuid4()),
        )
    )

    assert scheduler.submissions == []


async def test_with_no_executions_repository_never_treats_the_run_as_an_error_trigger() -> None:
    """Without an executions repo, the recursion guard degrades to "never
    an error run" rather than failing closed."""
    workflows = InMemoryWorkflowRepository()
    handler = _workflow(name="handler")
    await workflows.save(handler)
    main = _workflow(error_workflow_id=handler.id)
    await workflows.save(main)
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler)  # no executions repo

    await trigger.handle(
        ExecutionEvent(
            kind=KIND_EXECUTION_FAILED, execution_id=ExecutionId(uuid4()), workflow_id=main.id
        )
    )

    assert len(scheduler.submissions) == 1
    assert scheduler.submissions[0]["workflow_id"] == handler.id


async def test_a_failed_execution_the_repository_no_longer_has_is_not_an_error_trigger() -> None:
    workflows = InMemoryWorkflowRepository()
    handler = _workflow(name="handler")
    await workflows.save(handler)
    main = _workflow(error_workflow_id=handler.id)
    await workflows.save(main)
    executions = InMemoryExecutionRepository()  # execution never saved
    scheduler = RecordingScheduler()
    trigger = ErrorWorkflowTrigger(workflows, scheduler, executions)  # type: ignore[arg-type]

    await trigger.handle(
        ExecutionEvent(
            kind=KIND_EXECUTION_FAILED, execution_id=ExecutionId(uuid4()), workflow_id=main.id
        )
    )

    assert len(scheduler.submissions) == 1
    assert scheduler.submissions[0]["workflow_id"] == handler.id
