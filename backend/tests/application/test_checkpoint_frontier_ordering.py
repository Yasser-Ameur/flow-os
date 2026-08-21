"""The ordering mark carried by a frontier checkpoint.

The executor writes two kinds of checkpoint through two hooks. The *sequence*
hook fires inside every publish and records the ordering high-water mark before
the event reaches a subscriber. The *frontier* hook fires at batch and
loop-iteration boundaries and records the state a resumed run continues from.

They write to the same place, and one field is shared: ``schedule_sequence``.
It means "ordering ids up to here have been emitted", so it may only ever move
forward -- a resumed run numbers after it, and a mark that lagged would let
that run re-emit ids already in the stream.

A frontier is threaded through the batch code as a value, and is stamped with
the mark at the moment it is remembered. Publishing anything between that
stamp and the frontier write leaves the frontier carrying a mark the run has
already moved past. A loop iteration does exactly that: it remembers the
frontier, publishes ``loop.iteration.completed``, and only then checkpoints.

Against a store that enforces monotonicity -- which the port requires -- that
write is refused and the run dies. Against one that does not, it silently
lowers the durable mark and a resume re-emits ids. Every bounded loop hits it;
no concurrency is involved.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from sqlalchemy.pool import StaticPool

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.application.compiler import compile_workflow
from flowforge.application.events import EventBus
from flowforge.application.executor import WorkflowExecutor
from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.persistence import SqlCheckpointStore
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

    from flowforge.application.ports import CheckpointStore

MAX_ITERATIONS = 3


class _Once:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class _Again:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"again": True})


class _Registry:
    def get(self, node_type: str) -> object:
        return _Once() if node_type == "a" else _Again()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


def _looping_workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="looping",
        nodes=[
            Node(id=NodeId("a"), node_type="a", name="a"),
            Node(id=NodeId("b"), node_type="b", name="b"),
        ],
        edges=[
            Edge(id=EdgeId("a-b"), source=NodeId("a"), target=NodeId("b")),
            Edge(
                id=EdgeId("b-a-loop"),
                source=NodeId("b"),
                target=NodeId("a"),
                loop=LoopPolicy(max_iterations=MAX_ITERATIONS),
            ),
        ],
    )


class _MarkWatcher:
    """Records every mark either hook writes, in the order they were written."""

    def __init__(self) -> None:
        self.marks: list[tuple[str, int]] = []

    def hook(self, label: str) -> Callable[[ExecutionState], Awaitable[None]]:
        async def record(state: ExecutionState) -> None:
            self.marks.append((label, state.schedule_sequence))

        return record

    @property
    def regressions(self) -> list[tuple[tuple[str, int], tuple[str, int]]]:
        return [
            (previous, current)
            for previous, current in zip(self.marks, self.marks[1:], strict=False)
            if current[1] < previous[1]
        ]


async def test_a_frontier_checkpoint_never_carries_a_mark_the_run_moved_past() -> None:
    """The executor's own contract, watched at the seam.

    Both hooks write the same durable field, so the sequence they are called in
    is the sequence that field takes. It must be non-decreasing whatever else
    the run does.
    """
    watcher = _MarkWatcher()
    executor = WorkflowExecutor(
        plan=compile_workflow(_looping_workflow()),
        registry=_Registry(),
        bus=EventBus(),
    )

    state = await executor.execute(
        execution_id=ExecutionId(uuid4()),
        on_checkpoint=watcher.hook("frontier"),
        on_sequence_checkpoint=watcher.hook("sequence"),
    )

    assert state.status is ExecutionStatus.SUCCEEDED
    assert watcher.regressions == [], (
        "a checkpoint was written with an ordering mark lower than one already "
        f"written for the same run: {watcher.regressions}"
    )


async def test_the_final_frontier_covers_every_event_emitted() -> None:
    """A resume must start after the last id the run actually used."""
    watcher = _MarkWatcher()
    executor = WorkflowExecutor(
        plan=compile_workflow(_looping_workflow()),
        registry=_Registry(),
        bus=EventBus(),
    )

    state = await executor.execute(
        execution_id=ExecutionId(uuid4()),
        on_checkpoint=watcher.hook("frontier"),
        on_sequence_checkpoint=watcher.hook("sequence"),
    )

    frontier = [mark for label, mark in watcher.marks if label == "frontier"]
    assert frontier, "a looping run wrote no frontier checkpoint at all"
    assert max(frontier) <= state.schedule_sequence


@pytest.fixture
async def sql_checkpoints() -> AsyncIterator[CheckpointStore]:
    """The store a deployment actually wires, on its own file-free engine."""
    engine = create_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield SqlCheckpointStore(create_session_factory(engine))
    await engine.dispose()


async def test_a_bounded_loop_completes_against_a_durable_checkpoint_store(
    sql_checkpoints: CheckpointStore,
) -> None:
    """The user-visible consequence, end to end.

    Nothing exotic: one workflow with one bounded loop, one worker, the
    checkpoint store a deployment configures. If the frontier mark lags, the
    store refuses the write, the exception unwinds the run, and the job is
    nacked back onto the queue to fail the same way forever.
    """
    workflow = _looping_workflow()
    queue = MemoryJobQueue()
    scheduler = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=EventBus(),
        checkpoints=sql_checkpoints,
    )
    execution_id = ExecutionId(uuid4())
    await scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)

    assert await scheduler.run_one() is True

    assert await queue.claim() is None, (
        "the looping run was nacked back onto the queue instead of completing"
    )
    stored = await sql_checkpoints.get(execution_id)
    assert stored.state.loop_iterations[EdgeId("b-a-loop")] == MAX_ITERATIONS
