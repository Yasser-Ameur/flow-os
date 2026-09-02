"""Tests for ``SchedulerWorkflowInvoker``.

A stub scheduler stands in for the real ``Scheduler`` in most of these
tests: its ``submit`` records the call and writes the child's initial
``PENDING`` snapshot -- including ``parent_execution_id`` and the depth
marker -- the same way the real ``Scheduler.submit`` does. The regression
test at the bottom uses a *real* ``Scheduler`` with a queue that runs the
child job eagerly, inline, to prove the actual ordering fix: ``submit``
records ``parent_execution_id`` before the job is even enqueued, so a child
fast enough to finish before ``invoke`` returns still has a parent to
report back to.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import KIND_JOB_FAILED, KIND_JOB_SUCCEEDED, EventBus
from flowforge.application.scheduler import DEPTH_KEY, Scheduler
from flowforge.application.workflow_call_completion import WorkflowCallCompletion
from flowforge.application.workflow_calls import SchedulerWorkflowInvoker
from flowforge.domain.execution import (
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import InMemoryExecutionRepository
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping


class RecordingScheduler:
    """Stub standing in for ``Scheduler.submit``.

    Mirrors the one piece of real scheduler behaviour this invoker relies on:
    a submission with an explicit ``execution_id`` writes that execution's
    initial ``PENDING`` snapshot -- ``parent_execution_id`` and the
    ``DEPTH_KEY`` marker included -- before ``submit`` returns.
    """

    def __init__(self, executions: InMemoryExecutionRepository) -> None:
        self._executions = executions
        self.submissions: list[dict[str, object]] = []

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: ExecutionId | None = None,
        resume_from: ExecutionId | None = None,
        fail_error: object | None = None,
        parent_execution_id: ExecutionId | None = None,
        depth: int = 0,
    ) -> str:
        self.submissions.append(
            {
                "workflow_id": workflow_id,
                "payload": dict(payload or {}),
                "trigger": trigger,
                "execution_id": execution_id,
                "resume_from": resume_from,
                "fail_error": fail_error,
                "parent_execution_id": parent_execution_id,
                "depth": depth,
            }
        )
        assert execution_id is not None
        resolved_payload = dict(payload or {})
        if parent_execution_id is not None:
            resolved_payload[DEPTH_KEY] = depth
        await self._executions.save(
            ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow_id,
                status=ExecutionStatus.PENDING,
                started_at=datetime.now(UTC),
                trigger=trigger,
                inputs=resolved_payload,
                parent_execution_id=parent_execution_id,
            )
        )
        return str(uuid4())


async def test_invoke_submits_a_workflow_triggered_job_with_parent_and_depth() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler(executions)
    invoker = SchedulerWorkflowInvoker(scheduler)
    workflow_id = WorkflowId(uuid4())
    parent_execution_id = ExecutionId(uuid4())

    execution_id = await invoker.invoke(
        workflow_id=workflow_id,
        payload={"x": 1},
        parent_execution_id=parent_execution_id,
        depth=2,
    )

    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["workflow_id"] == workflow_id
    assert submission["trigger"] == "workflow"
    assert submission["execution_id"] == execution_id
    assert submission["parent_execution_id"] == parent_execution_id
    assert submission["depth"] == 3
    assert submission["payload"] == {"x": 1}  # no dunder markers stuffed in by invoke() itself


async def test_invoke_stamps_parent_execution_id_and_depth_on_the_child_row() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = RecordingScheduler(executions)
    invoker = SchedulerWorkflowInvoker(scheduler)
    parent_execution_id = ExecutionId(uuid4())

    execution_id = await invoker.invoke(
        workflow_id=WorkflowId(uuid4()),
        payload={},
        parent_execution_id=parent_execution_id,
        depth=0,
    )

    stored = await executions.get(execution_id)
    assert stored.parent_execution_id == parent_execution_id
    assert stored.inputs[DEPTH_KEY] == 1


# --- regression: a child that finishes before invoke() returns -------------


class _NoopRunner:
    """Node runner that always succeeds immediately."""

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class _Registry:
    def get(self, node_type: str) -> object:
        return _NoopRunner()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> list[object]:
        return []


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


class _EagerJobQueue:
    """Wraps a real ``MemoryJobQueue`` but fully runs the job inline on ``enqueue``.

    Reproduces the exact race the bug report describes: a child fast enough
    to run to completion *inside the same call stack* as
    ``SchedulerWorkflowInvoker.invoke``, before that method's own ``await``
    on ``submit`` even returns.
    """

    def __init__(self) -> None:
        self._inner = MemoryJobQueue()
        self.scheduler: Scheduler | None = None

    async def enqueue(self, job: object) -> None:
        await self._inner.enqueue(job)  # type: ignore[arg-type]
        assert self.scheduler is not None
        await self.scheduler.run_one()

    async def claim(self, *, visibility_seconds: int = 60) -> object:
        return await self._inner.claim(visibility_seconds=visibility_seconds)

    async def ack(self, job: object) -> bool:
        return await self._inner.ack(job)  # type: ignore[arg-type]

    async def nack(self, job: object) -> bool:
        return await self._inner.nack(job)  # type: ignore[arg-type]

    async def owns(self, job: object) -> bool:
        return await self._inner.owns(job)  # type: ignore[arg-type]


def _trivial_workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="trivial-child",
        nodes=[Node(id=NodeId("n"), node_type="noop", name="n")],
        edges=[],
    )


def _paused_parent(execution_id: ExecutionId) -> ExecutionState:
    """A parent durably paused at a ``core.workflow.call``-typed waiting node."""
    node = NodeExecution(node_id=NodeId("call"), status=NodeStatus.WAITING)
    return ExecutionState(
        execution_id=execution_id,
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("call"): node},
        workflow_snapshot={
            "nodes": [{"id": "call", "node_type": "core.workflow.call", "config": {}}],
            "edges": [],
        },
    )


async def test_a_child_that_finishes_before_invoke_returns_still_resumes_its_parent() -> None:
    """Regression: ``invoke`` used to write ``parent_execution_id`` in a
    second call *after* ``submit`` returned, which lost the race for a
    child fast enough to finish (and publish ``job.succeeded``) inside that
    same ``submit`` call -- the completion subscriber found no parent link
    and the parent waited forever. ``Scheduler.submit`` now writes it onto
    the child's very first snapshot before the job is even enqueued, so this
    can no longer happen.
    """
    executions = InMemoryExecutionRepository()
    resume_scheduler = RecordingScheduler(executions)
    completion = WorkflowCallCompletion(executions, resume_scheduler)

    bus = EventBus()
    for kind in (KIND_JOB_SUCCEEDED, KIND_JOB_FAILED):
        bus.subscribe(completion.handle, kind=kind)

    child_workflow = _trivial_workflow()
    child_queue = _EagerJobQueue()
    child_scheduler = Scheduler(
        queue=child_queue,  # type: ignore[arg-type]
        provider=_Provider(child_workflow),
        registry=_Registry(),  # type: ignore[arg-type]
        executions=executions,
        bus=bus,
    )
    child_queue.scheduler = child_scheduler
    invoker = SchedulerWorkflowInvoker(child_scheduler)

    parent_id = ExecutionId(uuid4())
    await executions.save(_paused_parent(parent_id))

    execution_id = await invoker.invoke(
        workflow_id=child_workflow.id,
        payload={},
        parent_execution_id=parent_id,
        depth=0,
    )

    # The child ran fully, synchronously, inside `invoke()` itself (the
    # eager queue's `enqueue` claims and runs it before returning) -- and
    # its row already carries the parent link at that point.
    child = await executions.get(execution_id)
    assert child.status is ExecutionStatus.SUCCEEDED
    assert child.parent_execution_id == parent_id

    # The completion subscriber, given that link, found and resumed the
    # parent -- the exact step the old write-after-submit ordering skipped.
    assert len(resume_scheduler.submissions) == 1
    assert resume_scheduler.submissions[0]["resume_from"] == parent_id
    assert (await executions.get(parent_id)).status is ExecutionStatus.PENDING
