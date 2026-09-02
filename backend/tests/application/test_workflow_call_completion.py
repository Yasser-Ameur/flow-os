"""Tests for ``WorkflowCallCompletion``.

Uses a real ``InMemoryExecutionRepository`` (the CAS fencing this subscriber
relies on is the point under test) and a recording stub scheduler standing in
for ``Scheduler.submit``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_SUCCEEDED,
    ExecutionEvent,
)
from flowforge.application.workflow_call_completion import WorkflowCallCompletion
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.repositories import InMemoryExecutionRepository

if TYPE_CHECKING:
    from collections.abc import Mapping


class RecordingScheduler:
    """Stub standing in for ``Scheduler.submit``, recording every call."""

    def __init__(self) -> None:
        self.submissions: list[dict[str, object]] = []

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: ExecutionId | None = None,
        resume_from: ExecutionId | None = None,
        fail_error: ExecutionError | None = None,
        parent_execution_id: ExecutionId | None = None,
        depth: int = 0,
    ) -> str:
        self.submissions.append(
            {
                "workflow_id": workflow_id,
                "payload": dict(payload or {}),
                "trigger": trigger,
                "resume_from": resume_from,
                "fail_error": fail_error,
            }
        )
        return str(uuid4())


def _parent_state(
    *,
    execution_id: ExecutionId,
    waiting_node_id: str = "call",
    node_type: str = "core.workflow.call",
    config: Mapping[str, object] | None = None,
    status: ExecutionStatus = ExecutionStatus.PAUSED,
) -> ExecutionState:
    node = NodeExecution(node_id=NodeId(waiting_node_id), status=NodeStatus.WAITING)
    return ExecutionState(
        execution_id=execution_id,
        workflow_id=WorkflowId(uuid4()),
        status=status,
        started_at=datetime.now(UTC),
        nodes={NodeId(waiting_node_id): node},
        workflow_snapshot={
            "nodes": [
                {"id": waiting_node_id, "node_type": node_type, "config": dict(config or {})}
            ],
            "edges": [],
        },
    )


def _child_state(
    *,
    execution_id: ExecutionId,
    parent_execution_id: ExecutionId | None,
    status: ExecutionStatus,
    nodes: Mapping[NodeId, NodeExecution] | None = None,
    edges: list[dict[str, object]] | None = None,
    error: ExecutionError | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id,
        workflow_id=WorkflowId(uuid4()),
        status=status,
        started_at=datetime.now(UTC),
        nodes=nodes or {},
        error=error,
        parent_execution_id=parent_execution_id,
        workflow_snapshot={
            "nodes": [{"id": str(nid)} for nid in (nodes or {})],
            "edges": edges or [],
        },
    )


def _event(kind: str, execution_id: ExecutionId, workflow_id: WorkflowId) -> ExecutionEvent:
    return ExecutionEvent(kind=kind, execution_id=execution_id, workflow_id=workflow_id)


async def test_succeeded_child_resumes_parent_with_terminal_outputs() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    parent = _parent_state(execution_id=parent_id)
    await executions.save(parent)

    child_id = ExecutionId(uuid4())
    sink = NodeId("sink")
    succeeded_node = NodeExecution(node_id=sink, status=NodeStatus.SUCCEEDED, output={"text": "hi"})
    child = _child_state(
        execution_id=child_id,
        parent_execution_id=parent_id,
        status=ExecutionStatus.SUCCEEDED,
        nodes={sink: succeeded_node},
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["resume_from"] == parent_id
    assert submission["fail_error"] is None
    payload = submission["payload"]
    assert payload["status"] == "succeeded"
    assert payload["outputs"] == {"sink": {"text": "hi"}}
    assert payload["error"] is None
    assert (await executions.get(parent_id)).status is ExecutionStatus.PENDING


async def test_failed_child_fails_the_parent_by_default() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id))

    child_id = ExecutionId(uuid4())
    child_error = ExecutionError(ErrorKind.RUNTIME, "boom")
    child = _child_state(
        execution_id=child_id,
        parent_execution_id=parent_id,
        status=ExecutionStatus.FAILED,
        error=child_error,
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_FAILED, child_id, child.workflow_id))

    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["resume_from"] == parent_id
    assert submission["fail_error"] == child_error


async def test_cancelled_child_with_fail_on_child_failure_false_resumes_successfully() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(
        _parent_state(execution_id=parent_id, config={"fail_on_child_failure": False})
    )

    child_id = ExecutionId(uuid4())
    child_error = ExecutionError(ErrorKind.CANCELLED, "cancelled by user")
    child = _child_state(
        execution_id=child_id,
        parent_execution_id=parent_id,
        status=ExecutionStatus.CANCELLED,
        error=child_error,
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_CANCELLED, child_id, child.workflow_id))

    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["fail_error"] is None
    payload = submission["payload"]
    assert payload["status"] == "cancelled"
    assert payload["outputs"] is None
    assert payload["error"] == {"kind": "cancelled", "message": "cancelled by user"}


async def test_ignores_a_child_with_no_parent() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)
    child = _child_state(
        execution_id=ExecutionId(uuid4()),
        parent_execution_id=None,
        status=ExecutionStatus.SUCCEEDED,
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child.execution_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_parent_that_is_not_paused() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id, status=ExecutionStatus.RUNNING))

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_parent_waiting_on_a_different_node_type() -> None:
    """A `core.wait` pause never resumes through this subscriber."""
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id, node_type="core.wait"))

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_still_running_child() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id))
    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.RUNNING
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_child_the_repository_no_longer_has() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    await completion.handle(
        _event(KIND_EXECUTION_SUCCEEDED, ExecutionId(uuid4()), WorkflowId(uuid4()))
    )

    assert scheduler.submissions == []


async def test_ignores_a_child_whose_parent_no_longer_exists() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id,
        parent_execution_id=ExecutionId(uuid4()),
        status=ExecutionStatus.SUCCEEDED,
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_paused_parent_with_no_waiting_node() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    parent = ExecutionState(
        execution_id=parent_id,
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
    )
    await executions.save(parent)

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_parent_whose_snapshot_nodes_is_not_a_list() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    waiting_node = NodeExecution(node_id=NodeId("call"), status=NodeStatus.WAITING)
    parent = ExecutionState(
        execution_id=parent_id,
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("call"): waiting_node},
        workflow_snapshot={"nodes": "not-a-list"},
    )
    await executions.save(parent)

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_ignores_a_parent_whose_snapshot_has_no_matching_node() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    waiting_node = NodeExecution(node_id=NodeId("call"), status=NodeStatus.WAITING)
    parent = ExecutionState(
        execution_id=parent_id,
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("call"): waiting_node},
        workflow_snapshot={"nodes": [{"id": "some-other-node", "node_type": "core.workflow.call"}]},
    )
    await executions.save(parent)

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []


async def test_synthesizes_a_runtime_error_for_a_failed_child_with_no_error_recorded() -> None:
    """A failed child that never got an ``ExecutionError`` attached still
    produces a well-formed failure payload for the parent."""
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id))

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.FAILED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_FAILED, child_id, child.workflow_id))

    submission = scheduler.submissions[0]
    error = submission["fail_error"]
    assert error.kind is ErrorKind.RUNTIME
    assert str(child_id) in error.message
    assert "failed" in error.message


async def test_synthesizes_a_cancelled_error_for_a_cancelled_child_with_no_error_recorded() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_parent_state(execution_id=parent_id))

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.CANCELLED
    )
    await executions.save(child)

    await completion.handle(_event(KIND_EXECUTION_CANCELLED, child_id, child.workflow_id))

    submission = scheduler.submissions[0]
    error = submission["fail_error"]
    assert error.kind is ErrorKind.CANCELLED
    assert str(child_id) in error.message


class _AlwaysFailTransitionRepo:
    """Wraps a real repository but loses every ``transition`` race."""

    def __init__(self, inner: InMemoryExecutionRepository) -> None:
        self._inner = inner

    async def transition(self, *args: object, **kwargs: object) -> bool:
        return False

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_loses_the_resume_cas_race_and_does_not_submit() -> None:
    inner = InMemoryExecutionRepository()
    executions = _AlwaysFailTransitionRepo(inner)
    scheduler = RecordingScheduler()
    completion = WorkflowCallCompletion(executions, scheduler)  # type: ignore[arg-type]

    parent_id = ExecutionId(uuid4())
    await inner.save(_parent_state(execution_id=parent_id))

    child_id = ExecutionId(uuid4())
    child = _child_state(
        execution_id=child_id, parent_execution_id=parent_id, status=ExecutionStatus.SUCCEEDED
    )
    await inner.save(child)

    await completion.handle(_event(KIND_EXECUTION_SUCCEEDED, child_id, child.workflow_id))

    assert scheduler.submissions == []
