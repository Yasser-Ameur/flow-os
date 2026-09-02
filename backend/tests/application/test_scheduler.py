"""Tests for the job scheduler."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_JOB_FAILED,
    KIND_JOB_STARTED,
    KIND_JOB_SUCCEEDED,
    KIND_NODE_STARTED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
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


async def _sequence_of(
    workflow: DomainWorkflow,
    registry: StubRegistry,
    *,
    kind: str,
    node_id: str | None = None,
    iteration: int | None = None,
) -> int:
    """Return the ``schedule_sequence`` of the first matching event.

    Runs ``workflow`` once, disposably (its own queue/bus/registry, touching
    none of the caller's state), to find exactly where a given event lands in
    the publish order -- event ordering depends on the graph shape (edges add
    a ``route.evaluated`` before their target's ``node.started``), so deriving
    it here beats hand-counting and re-breaking every time the graph changes.
    """
    found: list[int] = []

    async def watch(event: ExecutionEvent) -> None:
        if found or event.kind != kind:
            return
        if node_id is not None and event.node_id != NodeId(node_id):
            return
        if iteration is not None and event.iteration != iteration:
            return
        found.append(event.schedule_sequence)

    bus = EventBus()
    bus.subscribe(watch)
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(), workflows={workflow.id: workflow}, registry=registry, bus=bus
    )
    await scheduler.submit(workflow_id=workflow.id)
    await scheduler.run_one()
    (sequence,) = found
    return sequence


async def _sequence_of_resume(
    workflow: DomainWorkflow,
    registry: StubRegistry,
    checkpoint: ExecutionCheckpoint,
    *,
    kind: str,
    node_id: str | None = None,
) -> int:
    """Like :func:`_sequence_of`, but for resuming ``checkpoint`` instead of a
    fresh run -- numbering continues from the checkpoint's own high-water
    mark, so a fresh run's sequence numbers do not apply.
    """
    found: list[int] = []

    async def watch(event: ExecutionEvent) -> None:
        if found or event.kind != kind:
            return
        if node_id is not None and event.node_id != NodeId(node_id):
            return
        found.append(event.schedule_sequence)

    bus = EventBus()
    bus.subscribe(watch)
    disposable_checkpoints = InMemoryCheckpointStore()
    await disposable_checkpoints.save(checkpoint)
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=registry,
        bus=bus,
        checkpoints=disposable_checkpoints,
    )
    await scheduler.submit(workflow_id=workflow.id, resume_from=checkpoint.state.execution_id)
    await scheduler.run_one()
    (sequence,) = found
    return sequence


class _CrashAtSequence:
    """A :class:`CheckpointStore` wrapper simulating a worker crash.

    Raises once, from ``mark_sequence`` -- the durable ordering-mark write the
    executor makes right before publishing each event (see
    ``WorkflowExecutor._publish``) -- when the checkpoint's schedule sequence
    reaches ``target``. This is the sanctioned crash point: unlike a raising
    ``EventBus`` subscriber (isolated by design; see ``test_events.py``), an
    exception here is not application code reacting to an event but the
    scheduler's own durable write failing, so it genuinely propagates out of
    the executor and the job, the same way a worker process dying would.
    """

    def __init__(self, inner: InMemoryCheckpointStore, *, target: int, message: str) -> None:
        self._inner = inner
        self._target = target
        self._message = message

    async def save(self, checkpoint: ExecutionCheckpoint) -> None:
        await self._inner.save(checkpoint)

    async def mark_sequence(self, checkpoint: ExecutionCheckpoint) -> None:
        if checkpoint.state.schedule_sequence == self._target:
            raise RuntimeError(self._message)
        await self._inner.mark_sequence(checkpoint)

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        return await self._inner.get(execution_id)

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        return await self._inner.ordering_floor(execution_id)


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


async def test_a_raising_execution_failed_subscriber_does_not_prevent_the_failed_snapshot() -> None:
    """A subscriber's own failure (e.g. the error-workflow trigger's submit
    call blowing up) must not stop the run from ending FAILED: EventBus
    isolates subscribers, so the executor's publish of `execution.failed`
    returns normally regardless of what a subscriber does with it.
    """

    async def fail(context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")

    bus = EventBus()
    recorder = EventRecorder(bus)

    async def raising_subscriber(event: ExecutionEvent) -> None:
        raise RuntimeError("simulated error-workflow submit failure")

    bus.subscribe(raising_subscriber, kind=KIND_EXECUTION_FAILED)
    queue = MemoryJobQueue()
    workflow = _workflow([_node("a")], [])
    executions = InMemoryExecutionRepository()
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": fail}),
        bus=bus,
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True  # must not raise

    failed = await _wait_for(recorder, KIND_JOB_FAILED)
    assert failed.error is not None
    (state,) = await executions.list()
    assert state.status is ExecutionStatus.FAILED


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
    workflow = _workflow([_node("a")], [])
    crash_sequence = await _sequence_of(
        workflow, StubRegistry({"a": _noop([])}), kind=KIND_NODE_STARTED, node_id="a"
    )
    queue = MemoryJobQueue()
    scheduler = _make_scheduler(
        queue=queue,
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        checkpoints=_CrashAtSequence(
            InMemoryCheckpointStore(), target=crash_sequence, message="handler boom"
        ),
    )
    await scheduler.submit(workflow_id=workflow.id)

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
    crash_sequence = await _sequence_of(
        workflow,
        StubRegistry({"a": _noop([]), "b": _noop([])}),
        kind=KIND_NODE_STARTED,
        node_id="b",
    )

    first_scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=registry,
        checkpoints=_CrashAtSequence(
            checkpoints, target=crash_sequence, message="worker died mid-run"
        ),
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


async def test_repeated_resume_never_reuses_schedule_sequence() -> None:
    calls: list[str] = []
    sequences: list[int] = []
    checkpoints = InMemoryCheckpointStore()
    workflow = _workflow(
        [_node("a"), _node("b"), _node("c")],
        [_edge("a", "b"), _edge("b", "c")],
    )
    registry = StubRegistry(
        {node_id: _recording_noop(node_id, calls) for node_id in ("a", "b", "c")}
    )
    execution_id = ExecutionId(uuid4())

    probe_registry = StubRegistry(
        {node_id: _recording_noop(node_id, []) for node_id in ("a", "b", "c")}
    )

    async def run_until_crash(
        crash_node: str,
        *,
        resume: bool,
    ) -> None:
        if resume:
            crash_sequence = await _sequence_of_resume(
                workflow,
                probe_registry,
                await checkpoints.get(execution_id),
                kind=KIND_NODE_STARTED,
                node_id=crash_node,
            )
        else:
            crash_sequence = await _sequence_of(
                workflow, probe_registry, kind=KIND_NODE_STARTED, node_id=crash_node
            )

        bus = EventBus()

        async def record(event: ExecutionEvent) -> None:
            if event.schedule_sequence is not None:
                sequences.append(event.schedule_sequence)

        bus.subscribe(record)
        scheduler = _make_scheduler(
            queue=MemoryJobQueue(),
            workflows={workflow.id: workflow},
            registry=registry,
            bus=bus,
            checkpoints=_CrashAtSequence(
                checkpoints, target=crash_sequence, message=f"worker crashed at {crash_node}"
            ),
        )
        await scheduler.submit(
            workflow_id=workflow.id,
            execution_id=None if resume else execution_id,
            resume_from=execution_id if resume else None,
        )
        with pytest.raises(RuntimeError, match=crash_node):
            await scheduler.run_one()

    await run_until_crash("b", resume=False)
    # The mark, not the envelope: a crash lands between batches, so the last
    # stored frontier is by definition older than the last event emitted.
    first_high_watermark = await checkpoints.ordering_floor(execution_id)
    assert first_high_watermark == sequences[-1]

    await run_until_crash("c", resume=True)
    second_high_watermark = await checkpoints.ordering_floor(execution_id)
    assert second_high_watermark == sequences[-1]
    assert second_high_watermark > first_high_watermark

    final_bus = EventBus()

    async def record_final(event: ExecutionEvent) -> None:
        if event.schedule_sequence is not None:
            sequences.append(event.schedule_sequence)

    final_bus.subscribe(record_final)
    final = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=registry,
        bus=final_bus,
        checkpoints=checkpoints,
    )
    await final.submit(workflow_id=workflow.id, resume_from=execution_id)
    assert await final.run_one() is True

    assert calls == ["a", "b", "c"]
    assert sequences == sorted(sequences)
    assert len(sequences) == len(set(sequences))


def _recording_noop(node_id: str, calls: list[str]):
    async def run(context: NodeContext) -> NodeResult:
        calls.append(node_id)
        return NodeResult.success()

    return run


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
    assert (await checkpoints.get(execution_id)).inputs == {"x": 1}


async def test_bounded_loop_resume_after_crash_keeps_iteration_and_inputs() -> None:
    seen: list[tuple[str, dict[str, object]]] = []
    checkpoints = InMemoryCheckpointStore()

    async def node_a(context: NodeContext) -> NodeResult:
        seen.append(("a", dict(context.workflow_inputs)))
        return NodeResult.success()

    async def node_b(context: NodeContext) -> NodeResult:
        seen.append(("b", dict(context.workflow_inputs)))
        return NodeResult.success({"again": True})

    loop_edge = Edge(
        id=EdgeId("b-a-loop"),
        source=NodeId("b"),
        target=NodeId("a"),
        loop=LoopPolicy(max_iterations=3),
    )
    workflow = _workflow(
        [_node("a"), _node("b")],
        [_edge("a", "b"), loop_edge],
    )
    execution_id = ExecutionId(uuid4())

    async def probe_a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    async def probe_b(context: NodeContext) -> NodeResult:
        return NodeResult.success({"again": True})

    crash_sequence = await _sequence_of(
        workflow,
        StubRegistry({"a": probe_a, "b": probe_b}),
        kind=KIND_NODE_STARTED,
        node_id="b",
        iteration=3,
    )

    first = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": node_a, "b": node_b}),
        checkpoints=_CrashAtSequence(
            checkpoints, target=crash_sequence, message="crash during loop iteration three"
        ),
    )
    await first.submit(
        workflow_id=workflow.id,
        execution_id=execution_id,
        payload={"original": True},
    )

    with pytest.raises(RuntimeError, match="iteration three"):
        await first.run_one()

    crashed = await checkpoints.get(execution_id)
    assert crashed.state.loop_iterations[EdgeId("b-a-loop")] == 2
    # The crash lands between batches of iteration three. Checkpoints are
    # iteration frontiers, so its already-started first batch is delivered at
    # least once and may run again on resume.
    assert [name for name, _ in seen] == ["a", "b", "a", "b", "a"]

    second = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": node_a, "b": node_b}),
        checkpoints=checkpoints,
    )
    await second.submit(
        workflow_id=workflow.id,
        resume_from=execution_id,
        payload={"original": False},
    )
    assert await second.run_one() is True

    resumed = await checkpoints.get(execution_id)
    assert resumed.state.loop_iterations[EdgeId("b-a-loop")] == 3
    assert [name for name, _ in seen] == ["a", "b", "a", "b", "a", "a", "b"]
    assert sum(name == "b" for name, _ in seen) == 3
    assert all(inputs == {"original": True} for _, inputs in seen)
    assert resumed.inputs == {"original": True}


async def test_scheduler_cancels_an_active_execution_and_cleans_registry() -> None:
    started = asyncio.Event()
    executions = InMemoryExecutionRepository()

    async def blocking(context: NodeContext) -> NodeResult:
        started.set()
        await asyncio.Event().wait()
        return NodeResult.success()

    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": blocking}),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    worker = asyncio.create_task(scheduler.run_one())
    await asyncio.wait_for(started.wait(), timeout=2)

    assert await scheduler.cancel(execution_id) is True
    assert await asyncio.wait_for(worker, timeout=2) is True
    assert (await executions.get(execution_id)).status is ExecutionStatus.CANCELLED
    assert await scheduler.cancel(execution_id) is False


async def test_scheduler_acks_and_cancels_a_job_flagged_before_it_was_claimed() -> None:
    """A cancel that outlives its worker: the flag is set on a job's row
    before any worker ever claims it, so the claiming worker never compiles
    or runs the workflow -- it only reports the outcome the flag decided."""
    executions = InMemoryExecutionRepository()
    seen: list[dict[str, object]] = []
    bus = EventBus()
    recorder = EventRecorder(bus)
    workflow = _workflow([_node("a")], [])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop(seen)}),
        executions=executions,
        bus=bus,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await executions.request_cancel(execution_id) is True

    assert await scheduler.run_one() is True

    assert seen == []
    state = await executions.get(execution_id)
    assert state.status is ExecutionStatus.CANCELLED
    assert state.cancel_requested_at is None
    kinds = [event.kind for event in recorder.events]
    assert KIND_EXECUTION_CANCELLED in kinds
    assert KIND_JOB_FAILED in kinds
    assert KIND_NODE_STARTED not in kinds


async def test_executor_stops_at_the_next_batch_boundary_once_a_durable_cancel_lands() -> None:
    """A cancel requested against a run *another* replica is executing takes
    effect within one node attempt: the executor checks the durable flag at
    batch boundaries, the same places ``max_duration_seconds`` is checked."""
    executions = InMemoryExecutionRepository()
    seen: list[str] = []

    async def node_a(context: NodeContext) -> NodeResult:
        seen.append("a")
        # Simulates a cancel request reaching the row from an entirely
        # different process while this node is running.
        assert await executions.request_cancel(ExecutionId(context.execution_id))
        return NodeResult.success()

    async def node_b(context: NodeContext) -> NodeResult:
        seen.append("b")
        return NodeResult.success()

    workflow = _workflow([_node("a"), _node("b")], [_edge("a", "b")])
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": node_a, "b": node_b}),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await scheduler.run_one() is True

    assert seen == ["a"]
    state = await executions.get(execution_id)
    assert state.status is ExecutionStatus.CANCELLED
    assert state.cancel_requested_at is None


async def test_resume_of_a_cancelled_execution_is_refused() -> None:
    """A resume job for a row that has already reached ``CANCELLED`` cannot
    apply its payload: ``_claim_resume``'s compare-and-swap only matches
    ``PENDING``/``PAUSED``, so a cancelled row loses the race the same way a
    concurrent resume-vs-resume race does."""
    executions = InMemoryExecutionRepository()
    checkpoints = InMemoryCheckpointStore()
    workflow = _workflow([_node("a")], [])
    execution_id = ExecutionId(uuid4())
    now = datetime.now(UTC)
    await executions.save(
        ExecutionState(
            execution_id=execution_id,
            workflow_id=workflow.id,
            status=ExecutionStatus.CANCELLED,
            started_at=now,
            finished_at=now,
        )
    )
    waiting_node = NodeExecution(NodeId("a")).start(1).suspend()
    await checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow.version,
            state=ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow.id,
                status=ExecutionStatus.PAUSED,
                started_at=now,
                nodes={NodeId("a"): waiting_node},
            ),
        )
    )
    bus = EventBus()
    recorder = EventRecorder(bus)
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        executions=executions,
        checkpoints=checkpoints,
        bus=bus,
    )
    await scheduler.submit(
        workflow_id=workflow.id, resume_from=execution_id, payload={"decision": "yes"}
    )

    assert await scheduler.run_one() is True

    assert (await executions.get(execution_id)).status is ExecutionStatus.CANCELLED
    kinds = [event.kind for event in recorder.events]
    assert KIND_JOB_FAILED in kinds


async def test_execution_snapshot_excludes_webhook_secret() -> None:
    executions = InMemoryExecutionRepository()
    secret = "do-not-persist-this-webhook-secret"
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="safe snapshot",
        nodes=[_node("a")],
        edges=[],
        webhook_secret=secret,
    )
    scheduler = _make_scheduler(
        queue=MemoryJobQueue(),
        workflows={workflow.id: workflow},
        registry=StubRegistry({"a": _noop([])}),
        executions=executions,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
    assert await scheduler.run_one() is True

    state = await executions.get(execution_id)
    assert state.workflow_snapshot["webhook_enabled"] is True
    assert secret not in repr(state.workflow_snapshot)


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
