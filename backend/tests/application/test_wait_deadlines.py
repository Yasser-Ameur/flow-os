"""The wait-deadline sweeper: expiring an unanswered ``core.wait`` pause.

Covers the scheduler side of ``timeout_seconds``/``on_timeout`` (see
``docs/engine.md#pause-and-resume``): the deadline is stamped at pause time,
the sweeper claims an expired wait exactly once even with two sweepers racing
the same store, ``on_timeout: "continue"`` resumes the node with an empty
output, and ``on_timeout: "fail"`` ends the run failed with
``ErrorKind.TIMEOUT`` on the waiting node.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import EventBus, ExecutionEvent
from flowforge.application.scheduler import Scheduler
from flowforge.application.wait_deadlines import WaitDeadlineSweeper, _on_timeout_policy
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionState,
    ExecutionStatus,
    NodeAttempt,
    NodeExecution,
    NodeStatus,
)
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


def _workflow(*, timeout_seconds: float | None, on_timeout: str = "fail") -> Workflow:
    config: dict[str, object] = {"timeout_seconds": timeout_seconds}
    if on_timeout is not None:
        config["on_timeout"] = on_timeout
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="pausable",
        nodes=[
            Node(id=NodeId("wait"), node_type="wait", name="wait", config=config),
            Node(id=NodeId("after"), node_type="echo", name="after"),
        ],
        edges=[Edge(id=EdgeId("wait-after"), source=NodeId("wait"), target=NodeId("after"))],
    )


def _mode_workflow(config: dict[str, object]) -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="pausable-mode",
        nodes=[
            Node(id=NodeId("wait"), node_type="wait", name="wait", config=config),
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


async def _pause(scheduler: Scheduler, workflow: Workflow, execution_id: ExecutionId) -> None:
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await scheduler.run_one() is True


async def test_deadline_and_token_are_stored_at_pause_time() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=30)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    before = datetime.now(UTC)
    await _pause(scheduler, workflow, execution_id)
    after = datetime.now(UTC)

    stored = await executions.get(execution_id)
    assert stored.status is ExecutionStatus.PAUSED
    assert stored.resume_token is not None
    assert len(stored.resume_token) > 20
    assert stored.resume_deadline is not None
    assert before + timedelta(seconds=30) <= stored.resume_deadline <= after + timedelta(seconds=30)


async def test_a_wait_with_no_timeout_gets_no_deadline() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=None)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    await _pause(scheduler, workflow, execution_id)

    stored = await executions.get(execution_id)
    assert stored.resume_deadline is None
    assert stored.resume_token is not None
    assert await executions.list_expired_waits(datetime.now(UTC) + timedelta(days=1)) == ()


async def test_two_sweepers_claim_one_expired_wait_exactly_once() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="continue")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper_a = WaitDeadlineSweeper(executions, scheduler)
    sweeper_b = WaitDeadlineSweeper(executions, scheduler)
    counts = await asyncio.gather(sweeper_a.tick(), sweeper_b.tick())

    assert sum(counts) == 1
    assert await queue.claim() is not None, "exactly one timeout job must have been enqueued"
    assert await queue.claim() is None, "only one sweeper may have won the claim"


async def test_on_timeout_fail_is_applied_directly_without_a_job() -> None:
    """``fail`` takes effect from ``tick`` alone -- ``run_one`` finds nothing.

    Regression for a live reproduction: submitting a timeout job made a
    short ``timeout_seconds`` deadline queue behind whatever the (possibly
    single) worker was already doing, so a ``timeout_seconds: 2`` wait could
    take as long as a busy worker's current attempt. Applying the failure
    directly on the row inside ``tick`` removes the job from this path
    entirely -- there is nothing left for a worker to claim.
    """
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.FAILED
    assert final.error is not None
    assert final.error.kind is ErrorKind.TIMEOUT
    assert await scheduler.run_one() is False, "no job should have been queued for on_timeout: fail"


async def test_on_timeout_continue_resumes_the_node_with_empty_output() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="continue")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def _record(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(_record)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    assert final.trigger == "timeout"
    assert any(event.kind == "job.succeeded" for event in events)


async def test_on_timeout_fail_ends_the_run_failed_with_timeout_kind() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def _record(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(_record)
    scheduler = _scheduler(queue, workflow, checkpoints, executions, bus)
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.FAILED
    assert final.error is not None
    assert final.error.kind is ErrorKind.TIMEOUT
    assert final.error.node_id == NodeId("wait")
    assert final.nodes[NodeId("wait")].status is NodeStatus.FAILED
    assert any(event.kind == "execution.failed" for event in events)
    assert any(event.kind == "job.failed" for event in events)


async def test_on_timeout_defaults_to_fail_when_unset() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout=None)
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.FAILED
    assert final.error is not None
    assert final.error.kind is ErrorKind.TIMEOUT


async def test_timeout_cancels_a_still_running_sub_workflow_child() -> None:
    """A timed-out wait durably cancels any children of the paused execution.

    Generic over the waiting node's type -- this fixture's ``wait`` node
    isn't ``core.workflow.call`` -- because ``Scheduler._cancel_children``
    only ever looks at ``parent_execution_id``, never at what kind of node is
    waiting. Exercises the real gap ``core.workflow.call``'s timeout would
    otherwise leave: an abandoned child left running forever.
    """
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    child_id = ExecutionId(uuid4())
    await executions.save(
        ExecutionState(
            execution_id=child_id,
            workflow_id=WorkflowId(uuid4()),
            status=ExecutionStatus.RUNNING,
            started_at=datetime.now(UTC),
        )
    )
    await executions.set_parent_execution_id(child_id, execution_id)
    already_done_id = ExecutionId(uuid4())
    await executions.save(
        ExecutionState(
            execution_id=already_done_id,
            workflow_id=WorkflowId(uuid4()),
            status=ExecutionStatus.SUCCEEDED,
            started_at=datetime.now(UTC),
        )
    )
    await executions.set_parent_execution_id(already_done_id, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1

    assert (await executions.get(child_id)).cancel_requested_at is not None
    # A child that already finished has nothing to cancel; the durable flag
    # is only ever set on PENDING/RUNNING rows in the first place.
    assert (await executions.get(already_done_id)).cancel_requested_at is None


async def test_timeout_cancels_a_three_level_sub_workflow_chain() -> None:
    """A -> B (paused) -> C (running): A's timeout cancels the whole chain.

    Not just A's direct child B: B's own child C must stop too, and B itself
    -- durably paused, not merely flagged -- gets the same
    ``PAUSED`` -> ``CANCELLED`` treatment ``POST /executions/{id}/cancel``
    gives a live paused run, including its checkpoint's waiting node marked
    ``CANCELLED``, since a bare ``request_cancel`` flag has no worker to ever
    notice it.
    """
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    a_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, a_id)

    # B: paused at its own waiting node, with a real checkpoint (the same
    # place `core.workflow.call`'s own pause would live), parented to A.
    b_id = ExecutionId(uuid4())
    b_workflow_id = WorkflowId(uuid4())
    b_wait_node = NodeExecution(
        node_id=NodeId("b_wait"),
        status=NodeStatus.WAITING,
        attempts=(NodeAttempt(number=1, status=NodeStatus.WAITING, started_at=datetime.now(UTC)),),
    )
    b_state = ExecutionState(
        execution_id=b_id,
        workflow_id=b_workflow_id,
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("b_wait"): b_wait_node},
    )
    await executions.save(b_state)
    await executions.set_parent_execution_id(b_id, a_id)
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=b_state, inputs={}
        )
    )

    # C: still running, parented to B (a grandchild of A).
    c_id = ExecutionId(uuid4())
    await executions.save(
        ExecutionState(
            execution_id=c_id,
            workflow_id=WorkflowId(uuid4()),
            status=ExecutionStatus.RUNNING,
            started_at=datetime.now(UTC),
        )
    )
    await executions.set_parent_execution_id(c_id, b_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1

    b_after = await executions.get(b_id)
    assert b_after.status is ExecutionStatus.CANCELLED
    b_checkpoint = await checkpoints.get(b_id)
    assert b_checkpoint.state.nodes[NodeId("b_wait")].status is NodeStatus.CANCELLED

    assert (await executions.get(c_id)).cancel_requested_at is not None


async def test_interval_mode_deadline_is_stamped_from_timeout_seconds() -> None:
    queue = MemoryJobQueue()
    workflow = _mode_workflow({"mode": "interval", "timeout_seconds": 30})
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    before = datetime.now(UTC)
    await _pause(scheduler, workflow, execution_id)
    after = datetime.now(UTC)

    stored = await executions.get(execution_id)
    assert stored.resume_deadline is not None
    assert before + timedelta(seconds=30) <= stored.resume_deadline <= after + timedelta(seconds=30)


async def test_interval_mode_forces_continue_on_expiry_even_with_on_timeout_fail() -> None:
    """``on_timeout: "fail"`` is ignored for mode 'interval': it always resumes."""
    queue = MemoryJobQueue()
    workflow = _mode_workflow({"mode": "interval", "timeout_seconds": 0, "on_timeout": "fail"})
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    assert final.trigger == "timeout"


async def test_at_mode_deadline_is_the_configured_instant() -> None:
    resume_at = datetime.now(UTC) + timedelta(seconds=30)
    queue = MemoryJobQueue()
    workflow = _mode_workflow({"mode": "at", "resume_at": resume_at.isoformat()})
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())

    await _pause(scheduler, workflow, execution_id)

    stored = await executions.get(execution_id)
    assert stored.resume_deadline == resume_at


def test_on_timeout_policy_defaults_when_no_waiting_node() -> None:
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
    )
    assert _on_timeout_policy(state) == "fail"


def test_on_timeout_policy_defaults_when_snapshot_nodes_is_not_a_list() -> None:
    waiting_node = NodeExecution(node_id=NodeId("wait"), status=NodeStatus.WAITING)
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("wait"): waiting_node},
        workflow_snapshot={"nodes": "not-a-list"},
    )
    assert _on_timeout_policy(state) == "fail"


def test_on_timeout_policy_defaults_when_no_matching_snapshot_node() -> None:
    waiting_node = NodeExecution(node_id=NodeId("wait"), status=NodeStatus.WAITING)
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("wait"): waiting_node},
        workflow_snapshot={"nodes": [{"id": "some-other-node"}]},
    )
    assert _on_timeout_policy(state) == "fail"


class _AlwaysFailTransitionRepo:
    """Wraps a real repository but loses every ``transition`` race."""

    def __init__(self, inner: InMemoryExecutionRepository) -> None:
        self._inner = inner

    async def transition(self, *args: object, **kwargs: object) -> bool:
        return False

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_sweeper_skips_an_expired_wait_that_loses_the_claim_race() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    inner = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, inner, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    racy_executions = _AlwaysFailTransitionRepo(inner)
    sweeper = WaitDeadlineSweeper(racy_executions, scheduler)  # type: ignore[arg-type]

    assert await sweeper.tick() == 0
    assert (await inner.get(execution_id)).status is ExecutionStatus.PAUSED


class _FailingFailWaitScheduler:
    def __init__(self, inner: Scheduler) -> None:
        self._inner = inner

    async def fail_expired_wait(self, *args: object, **kwargs: object) -> None:
        raise RuntimeError("boom")

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_sweeper_logs_and_skips_when_fail_expired_wait_raises() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="fail")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(
        executions,
        _FailingFailWaitScheduler(scheduler),  # type: ignore[arg-type]
    )

    assert await sweeper.tick() == 0
    # The claim CAS already moved the row to PENDING before the failure --
    # the sweeper does not roll it back on an unexpected scheduler error.
    assert (await executions.get(execution_id)).status is ExecutionStatus.PENDING


class _FailingSubmitScheduler:
    def __init__(self, inner: Scheduler) -> None:
        self._inner = inner

    async def submit(self, *args: object, **kwargs: object) -> str:
        raise RuntimeError("boom")

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_sweeper_logs_and_skips_when_submit_raises() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow(timeout_seconds=0, on_timeout="continue")
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(
        executions,
        _FailingSubmitScheduler(scheduler),  # type: ignore[arg-type]
    )

    assert await sweeper.tick() == 0
    assert (await executions.get(execution_id)).status is ExecutionStatus.PENDING


async def test_at_mode_forces_continue_on_expiry() -> None:
    queue = MemoryJobQueue()
    workflow = _mode_workflow(
        {"mode": "at", "resume_at": (datetime.now(UTC) + timedelta(seconds=1)).isoformat()}
    )
    checkpoints = InMemoryCheckpointStore()
    executions = InMemoryExecutionRepository()
    scheduler = _scheduler(queue, workflow, checkpoints, executions, EventBus())
    execution_id = ExecutionId(uuid4())
    await _pause(scheduler, workflow, execution_id)

    sweeper = WaitDeadlineSweeper(executions, scheduler)
    # Force the deadline into the past without waiting for real time to pass.
    stored = await executions.get(execution_id)
    await executions.save(replace(stored, resume_deadline=datetime.now(UTC) - timedelta(seconds=1)))

    assert await sweeper.tick() == 1
    assert await scheduler.run_one() is True

    final = await executions.get(execution_id)
    assert final.status is ExecutionStatus.SUCCEEDED
    assert final.trigger == "timeout"
