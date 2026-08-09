"""Tests for the job scheduler."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.events import (
    KIND_JOB_FAILED,
    KIND_JOB_STARTED,
    KIND_JOB_SUCCEEDED,
    KIND_NODE_STARTED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import ErrorKind, ExecutionState, ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryCheckpointStore,
    InMemoryExecutionRepository,
)
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.ports import JobQueue
    from flowforge.domain.graph import Workflow as DomainWorkflow


class Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class StubRegistry:
    """Registry mapping node types to scripted behaviours."""

    def __init__(self, runners: Mapping[str, object]) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else Runner(behavior)
            for node_type, behavior in runners.items()
        }

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners


class StubProvider:
    """Workflow provider backed by a plain dict."""

    def __init__(self, workflows: Mapping[WorkflowId, DomainWorkflow]) -> None:
        self._workflows = dict(workflows)

    async def get(self, workflow_id: WorkflowId) -> DomainWorkflow:
        return self._workflows[workflow_id]


class EventRecorder:
    """Records every event published on a bus."""

    def __init__(self, bus: EventBus) -> None:
        self.events: list[ExecutionEvent] = []
        bus.subscribe(self._handler)

    async def _handler(self, event: ExecutionEvent) -> None:
        self.events.append(event)


async def _wait_for(
    recorder: EventRecorder, kind: str, *, count: int = 1, timeout_seconds: float = 2.0
) -> ExecutionEvent | None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while loop.time() < deadline:
        matches = [e for e in recorder.events if e.kind == kind]
        if len(matches) >= count:
            return matches[-1]
        await asyncio.sleep(0.01)
    raise AssertionError(f"no {kind!r} event observed; got {[e.kind for e in recorder.events]}")


def _node(node_id: str, **config: object) -> Node:
    return Node(id=NodeId(node_id), node_type=node_id, name=f"node {node_id}", config=config)


def _edge(source: str, target: str) -> Edge:
    return Edge(id=EdgeId(f"{source}-{target}"), source=NodeId(source), target=NodeId(target))


def _workflow(
    nodes: Sequence[Node], edges: Sequence[Edge], *, workflow_id: str | None = None
) -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(workflow_id or uuid4()),
        name="wf",
        nodes=nodes,
        edges=edges,
    )


def _noop(seen: list[dict[str, object]]):
    async def run(context: NodeContext) -> NodeResult:
        seen.append(dict(context.config))
        return NodeResult.success(dict(context.config))

    return run


def _make_scheduler(
    *,
    queue: JobQueue,
    workflows: Mapping[WorkflowId, DomainWorkflow],
    registry: StubRegistry,
    bus: EventBus | None = None,
    executions: InMemoryExecutionRepository | None = None,
    checkpoints: InMemoryCheckpointStore | None = None,
) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=StubProvider(workflows),
        registry=registry,
        bus=bus,
        executions=executions,
        checkpoints=checkpoints,
    )


async def test_submit_enqueues_job_and_returns_id() -> None:
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
    )
    job_id = await scheduler.submit(workflow_id=workflow.id, payload={"x": 1}, trigger="webhook")

    job = await scheduler._queue.claim()  # type: ignore[attr-defined]
    assert job is not None
    assert job.job_id == job_id
    assert job.workflow_id == workflow.id
    assert job.trigger == "webhook"
    assert job.payload == {"x": 1}
    assert job.execution_id is None


async def test_run_one_reuses_job_execution_id() -> None:
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        bus=bus,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await scheduler.run_one() is True

    started = await _wait_for(recorder, KIND_JOB_STARTED)
    succeeded = await _wait_for(recorder, KIND_JOB_SUCCEEDED)
    assert started.execution_id == execution_id
    assert succeeded.execution_id == execution_id


async def test_submit_records_pending_snapshot() -> None:
    executions = InMemoryExecutionRepository()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    snapshot = await executions.get(execution_id)
    assert snapshot.status is ExecutionStatus.PENDING
    assert snapshot.workflow_id == workflow.id
    assert snapshot.error is None


async def test_submit_skips_snapshot_without_repository() -> None:
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
    )
    await scheduler.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))

    job = await scheduler._queue.claim()  # type: ignore[attr-defined]
    assert job is not None


async def test_missing_workflow_records_failed_execution() -> None:
    executions = InMemoryExecutionRepository()
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={},
        registry=StubRegistry({}),
        executions=executions,
    )
    missing = WorkflowId(uuid4())
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=missing, execution_id=execution_id)

    assert await scheduler.run_one() is True

    snapshot = await executions.get(execution_id)
    assert snapshot.status is ExecutionStatus.FAILED
    assert snapshot.error is not None
    assert snapshot.error.kind is ErrorKind.CONFIGURATION
    assert str(missing) in snapshot.error.message


async def test_run_one_returns_false_when_queue_empty() -> None:
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={},
        registry=StubRegistry({}),
    )
    assert await scheduler.run_one() is False


async def test_success_acks_job_and_publishes_events() -> None:
    seen: list[dict[str, object]] = []
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a", x="{{ workflow.x }}")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop(seen)}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id, payload={"x": 1})

    assert await scheduler.run_one() is True

    assert await queue.claim() is None
    assert seen == [{"x": 1}]
    started = await _wait_for(recorder, KIND_JOB_STARTED)
    succeeded = await _wait_for(recorder, KIND_JOB_SUCCEEDED)
    assert started.execution_id == succeeded.execution_id
    assert succeeded.workflow_id == workflow.id
    assert succeeded.execution_id is not None


async def test_node_failure_acks_job_and_publishes_failed() -> None:
    async def fail(context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")

    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": fail}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True

    assert await queue.claim() is None
    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert failed.error is not None
    assert failed.error.kind is ErrorKind.RUNTIME
    assert "boom" in failed.error.message


async def test_missing_workflow_acks_job_as_configuration_failure() -> None:
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    scheduler = _make_scheduler(
        queue=queue,
        workflows={},
        registry=StubRegistry({}),
        bus=bus,
    )
    missing = WorkflowId(uuid4())
    await scheduler.submit(workflow_id=missing)

    assert await scheduler.run_one() is True

    assert await queue.claim() is None
    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert failed is not None
    assert failed.error is not None
    assert failed.error.kind is ErrorKind.CONFIGURATION
    assert str(missing) in failed.error.message


async def test_invalid_workflow_acks_job_as_configuration_failure() -> None:
    cyclic = Workflow(
        id=WorkflowId(uuid4()),
        name="cycle",
        version=1,
        nodes={NodeId("a"): _node("a"), NodeId("b"): _node("b")},
        edges=(
            Edge(id=EdgeId("ab"), source=NodeId("a"), target=NodeId("b")),
            Edge(id=EdgeId("ba"), source=NodeId("b"), target=NodeId("a")),
        ),
    )
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    scheduler = _make_scheduler(
        queue=queue,
        workflows={cyclic.id: cyclic},
        registry=StubRegistry({"a": _noop([]), "b": _noop([])}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=cyclic.id)

    assert await scheduler.run_one() is True

    assert await queue.claim() is None
    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert failed.error is not None
    assert failed.error.kind is ErrorKind.CONFIGURATION


async def test_unexpected_error_nacks_job_and_reraises() -> None:
    bus = EventBus()
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    async def exploding(event: ExecutionEvent) -> None:
        if event.kind == KIND_NODE_STARTED:
            raise RuntimeError("handler boom")

    bus.subscribe(exploding)

    with pytest.raises(RuntimeError, match="handler boom"):
        await scheduler.run_one()

    requeued = await queue.claim()
    assert requeued is not None
    assert requeued.workflow_id == workflow.id


async def test_execution_state_observable_via_failed_event() -> None:
    async def fail(context: NodeContext) -> NodeResult:
        return NodeResult.failure("nope")

    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": fail}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    await scheduler.run_one()

    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert isinstance(failed, ExecutionEvent)
    assert failed.execution_id is not None


async def test_run_forever_processes_until_cancelled() -> None:
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)
    await scheduler.submit(workflow_id=workflow.id)

    task = asyncio.create_task(scheduler.run_forever(poll_interval=0.01))
    await _wait_for(recorder, KIND_JOB_SUCCEEDED, count=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    succeeded = [e for e in recorder.events if e.kind == KIND_JOB_SUCCEEDED]
    assert len(succeeded) == 2
    assert await queue.claim() is None


async def test_run_forever_survives_unexpected_failure() -> None:
    bus = EventBus()
    recorder = EventRecorder(bus)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    calls = {"n": 0}

    async def flaky(event: ExecutionEvent) -> None:
        if event.kind == KIND_NODE_STARTED:
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("first attempt boom")

    bus.subscribe(flaky)

    task = asyncio.create_task(scheduler.run_forever(poll_interval=0.01))
    await _wait_for(recorder, KIND_JOB_SUCCEEDED)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert await queue.claim() is None


async def test_default_bus_is_created_when_omitted() -> None:
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True
    assert await queue.claim() is None


async def test_submit_records_resume_from_on_job() -> None:
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, resume_from=execution_id)

    job = await scheduler._queue.claim()  # type: ignore[attr-defined]
    assert job is not None
    assert job.resume_from == execution_id
    assert job.execution_id is None


async def test_run_saves_progress_checkpoints() -> None:
    checkpoints = InMemoryCheckpointStore()
    workflow = _workflow([_node("a"), _node("b")], [_edge("a", "b")])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([]), "b": _noop([])}),
        checkpoints=checkpoints,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await scheduler.run_one() is True

    checkpoint = await checkpoints.get(execution_id)
    assert checkpoint.workflow_version == workflow.version
    assert checkpoint.schema_version == CHECKPOINT_SCHEMA_VERSION
    assert checkpoint.state.status is ExecutionStatus.RUNNING
    assert checkpoint.state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert checkpoint.state.nodes[NodeId("b")].status is NodeStatus.SUCCEEDED


async def test_resume_continues_after_worker_crash() -> None:
    seen_a: list[dict[str, object]] = []
    seen_b: list[dict[str, object]] = []
    checkpoints = InMemoryCheckpointStore()
    workflow = _workflow([_node("a"), _node("b")], [_edge("a", "b")])
    registry = StubRegistry({"a": _noop(seen_a), "b": _noop(seen_b)})

    execution_id = ExecutionId(uuid4())

    async def crashing_b(event: ExecutionEvent) -> None:
        if event.kind == KIND_NODE_STARTED and event.node_id == "b":
            raise RuntimeError("worker died mid-run")

    first_bus = EventBus()
    first_bus.subscribe(crashing_b)
    first_scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=registry,
        bus=first_bus,
        checkpoints=checkpoints,
    )
    await first_scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    with pytest.raises(RuntimeError, match="worker died mid-run"):
        await first_scheduler.run_one()

    checkpoint = await checkpoints.get(execution_id)
    assert checkpoint.state.status is ExecutionStatus.RUNNING
    assert checkpoint.state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert checkpoint.state.nodes[NodeId("b")].status is NodeStatus.PENDING

    second_scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=registry,
        checkpoints=checkpoints,
    )
    await second_scheduler.submit(workflow_id=workflow.id, resume_from=execution_id)

    assert await second_scheduler.run_one() is True

    assert len(seen_a) == 1
    assert len(seen_b) == 1


async def test_resume_restores_original_inputs() -> None:
    seen: list[dict[str, object]] = []
    checkpoints = InMemoryCheckpointStore()

    async def flaky_b(context: NodeContext) -> NodeResult:
        seen.append(dict(context.workflow_inputs))
        if len(seen) == 1:
            raise RuntimeError("transient boom")
        return NodeResult.success()

    workflow = _workflow([_node("a"), _node("b")], [_edge("a", "b")])
    first_scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([]), "b": flaky_b}),
        checkpoints=checkpoints,
    )
    execution_id = ExecutionId(uuid4())
    await first_scheduler.submit(
        workflow_id=workflow.id,
        execution_id=execution_id,
        payload={"x": 1},
    )
    assert await first_scheduler.run_one() is True

    checkpoint = await checkpoints.get(execution_id)
    assert checkpoint.inputs == {"x": 1}

    second_scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([]), "b": flaky_b}),
        checkpoints=checkpoints,
    )
    await second_scheduler.submit(
        workflow_id=workflow.id,
        resume_from=execution_id,
        payload={"x": 999},
    )
    assert await second_scheduler.run_one() is True

    assert seen == [{"x": 1}, {"x": 1}]


async def test_resume_rejects_workflow_version_mismatch() -> None:
    checkpoints = InMemoryCheckpointStore()
    workflow_v1 = _workflow([_node("a")], [])
    workflow_v2 = workflow_v1.with_version(workflow_v1.version + 1)
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow_v2.id: workflow_v2},
        registry=StubRegistry({"a": _noop([])}),
        checkpoints=checkpoints,
    )
    execution_id = ExecutionId(uuid4())
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow_v1.version,
            state=ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow_v2.id,
                status=ExecutionStatus.RUNNING,
                started_at=datetime(2026, 1, 1, tzinfo=UTC),
            ),
        )
    )
    await scheduler.submit(workflow_id=workflow_v2.id, resume_from=execution_id)

    assert await scheduler.run_one() is True

    job = await scheduler._queue.claim()
    assert job is None


async def test_resume_without_checkpoint_store_fails_job() -> None:
    bus = EventBus()
    recorder = EventRecorder(bus)
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id, resume_from=ExecutionId(uuid4()))

    assert await scheduler.run_one() is True

    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert failed.error is not None
    assert failed.error.kind is ErrorKind.CONFIGURATION
