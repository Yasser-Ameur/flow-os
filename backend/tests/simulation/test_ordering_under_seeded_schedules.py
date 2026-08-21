"""The ordering guarantee, checked against generated schedules.

``docs/failure-semantics.md`` §9 states the claim under test:

    ``schedule_sequence`` is dense, unique, and strictly increasing **within
    one delivery**, and nowhere wider.

"Within one delivery" is the whole of it. §9 is explicit that duplicate
delivery puts two live publishers on one ``execution_id``, that ids therefore
repeat across them, and that read in arrival order they go backwards. So the
check groups by ``delivery_id`` and asserts inside each group only. Asserting
global uniqueness would be testing a promise the document does not make -- and
:func:`test_ordering_ids_repeat_across_deliveries` pins that the grouping is
load-bearing rather than decorative.

What is generated here is the schedule, not the calls. Every run drives the
real :class:`Scheduler` and :class:`WorkflowExecutor` through the same
sequence of operations; the seed decides only which pending coroutine resumes
next at each ``await``. That reaches the interleavings §10 names -- a
checkpoint landing between an event's ordering write and its subscribers, a
visibility window elapsing while a node is running -- without anyone choosing
the instant.

Two things make those interleavings reachable at all:

* A durable write suspends. ``InMemoryCheckpointStore`` does not, and a
  publish path that never suspends cannot interleave, so the checkpoint hook
  is wrapped in one that yields the way a real store does.
* The second scenario claims with a window that has already elapsed, so the
  run loses its lease at whatever point the schedule puts the loss. That is
  §9's own example, with the timing generated instead of chosen.

Seed count: 48, chosen as a time budget and not as a saturation point. 48 seeds
reach 44 distinct orderings of this workflow's publish stream, against exactly
one for a stock FIFO loop, and the count is still climbing at 48 -- so more
seeds would explore more, and the ceiling is that the whole module has to stay
inside a couple of seconds of a default gate people run on every commit. A
suite nobody waits for is a suite nobody runs. Raise ``SEEDS`` when hunting.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.events import EventBus, ExecutionEvent
from flowforge.application.scheduler import Scheduler
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import InMemoryCheckpointStore
from flowforge_sdk import NodeResult
from simulation.seeded_loop import run_seeded

if TYPE_CHECKING:
    from collections.abc import Sequence
    from uuid import UUID

    from flowforge.application.ports import Job
    from flowforge.domain.checkpoint import ExecutionCheckpoint
    from flowforge_sdk import NodeContext

SEEDS = range(48)
WIDTH = 6
"""Leaves in the parallel batch: enough coroutines in flight to permute."""
YIELDS = 3
"""Suspensions per node. Identical for every leaf, so completion order is
decided by the schedule alone and by nothing about the node."""


class _Yielding:
    """A node that suspends a fixed number of times and succeeds."""

    async def run(self, context: NodeContext) -> NodeResult:
        for _ in range(YIELDS):
            await asyncio.sleep(0)
        return NodeResult.success({"ok": True})


class _Registry:
    def get(self, node_type: str) -> object:
        return _Yielding()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[object]:
        return ()

    def effect(self, node_type: str) -> NodeEffect:
        return NodeEffect.PURE


class _Provider:
    def __init__(self, workflow: Workflow) -> None:
        self._workflow = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        return self._workflow


class _SuspendingCheckpoints:
    """``InMemoryCheckpointStore`` with the suspension a durable write has.

    A dict write completes without yielding, which closes exactly the window
    §10 describes -- between the ordering write and the subscribers it fences.
    Yielding here is what lets the schedule land something in it.
    """

    def __init__(self) -> None:
        self._inner = InMemoryCheckpointStore()

    async def save(self, checkpoint: ExecutionCheckpoint) -> None:
        await asyncio.sleep(0)
        await self._inner.save(checkpoint)

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        await asyncio.sleep(0)
        return await self._inner.get(execution_id)


class _ElapsedWindowQueue(MemoryJobQueue):
    """A queue whose visibility window is over the moment it is granted.

    Every claim is immediately overtakeable, so a second worker takes the job
    while the first is still running it and both publish to one execution.
    Where in the run that lands is the schedule's choice, not the test's.
    """

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        return await super().claim(visibility_seconds=0)


def _workflow() -> Workflow:
    nodes = [Node(id=NodeId("root"), node_type="yielding", name="root")]
    edges = []
    for index in range(WIDTH):
        leaf = f"leaf{index}"
        nodes.append(Node(id=NodeId(leaf), node_type="yielding", name=leaf))
        edges.append(Edge(id=EdgeId(f"root-{leaf}"), source=NodeId("root"), target=NodeId(leaf)))
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()), name="fan-out", nodes=nodes, edges=edges
    )


def _scheduler(queue: MemoryJobQueue, workflow: Workflow, bus: EventBus) -> Scheduler:
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=bus,
        checkpoints=_SuspendingCheckpoints(),
    )


async def _one_delivery() -> list[ExecutionEvent]:
    """One worker, one claim: the ordinary path."""
    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)
    workflow = _workflow()
    queue = MemoryJobQueue()
    worker = _scheduler(queue, workflow, bus)
    await worker.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))
    await worker.run_one()
    return events


async def _two_deliveries() -> list[ExecutionEvent]:
    """Two workers on one ``execution_id``, overlapping wherever the seed says."""
    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)
    workflow = _workflow()
    queue = _ElapsedWindowQueue()
    first = _scheduler(queue, workflow, bus)
    second = _scheduler(queue, workflow, bus)
    await first.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))
    await asyncio.gather(first.run_one(), second.run_one())
    return events


def _trace(events: Sequence[ExecutionEvent]) -> tuple[str, ...]:
    """The order FlowOS published in -- an ordering of FlowOS code, not a toy."""
    return tuple(f"{event.kind}@{event.node_id}" for event in events)


def _by_delivery(events: Sequence[ExecutionEvent]) -> dict[UUID | None, list[int]]:
    """Ordering ids per publisher, in the order that publisher's events arrived."""
    grouped: dict[UUID | None, list[int]] = defaultdict(list)
    for event in events:
        if event.schedule_sequence is not None:
            grouped[event.delivery_id].append(event.schedule_sequence)
    return dict(grouped)


def _assert_dense_within_each_delivery(events: Sequence[ExecutionEvent], seed: int) -> None:
    grouped = _by_delivery(events)
    assert grouped, f"seed {seed} published no numbered events at all"
    for delivery, numbers in grouped.items():
        assert sorted(numbers) == numbers, (
            f"seed {seed}: delivery {delivery} published ordering ids out of "
            f"order; re-run with ShuffledLoop({seed}) to replay it: {numbers}"
        )
        assert len(set(numbers)) == len(numbers), (
            f"seed {seed}: delivery {delivery} reused an ordering id; re-run "
            f"with ShuffledLoop({seed}) to replay it: {numbers}"
        )
        assert numbers == list(range(numbers[0], numbers[0] + len(numbers))), (
            f"seed {seed}: delivery {delivery} left a gap in its ordering ids; "
            f"re-run with ShuffledLoop({seed}) to replay it: {numbers}"
        )


def test_seeded_schedules_explore_distinct_orderings() -> None:
    """The shuffle must actually reorder FlowOS, or every result below is vacuous.

    Arrange the same run twice: once on a stock loop, once per seed. The stock
    loop is the control -- ``asyncio`` resumes ready callbacks FIFO, so it
    produces one interleaving no matter how often it is run, which is why the
    existing suites have to place gates by hand. If the seeded runs produced
    that same single ordering the shuffle would be dead, and a green invariant
    test would mean nothing.
    """
    control = set()
    for _ in range(4):
        loop = asyncio.SelectorEventLoop()
        try:
            control.add(_trace(loop.run_until_complete(_one_delivery())))
        finally:
            loop.close()

    explored = {seed: _trace(run_seeded(seed, _one_delivery())) for seed in SEEDS}

    assert len(control) == 1, (
        f"the unshuffled control produced {len(control)} orderings, so this "
        "workflow is not deterministic on a stock loop and the comparison "
        "below proves nothing about the shuffle"
    )
    distinct = set(explored.values())
    assert len(distinct) >= len(SEEDS) // 4, (
        f"{len(SEEDS)} seeds produced only {len(distinct)} distinct orderings "
        "of the executor's publishes; the shuffle is not reaching the code "
        "under test and every invariant asserted here is vacuous"
    )


@pytest.mark.parametrize("seed", [3, 17, 41])
def test_a_seed_replays_its_interleaving_exactly(seed: int) -> None:
    """The seed is the reproducer; a seed that does not replay is a flake report."""
    first = _trace(run_seeded(seed, _one_delivery()))
    second = _trace(run_seeded(seed, _one_delivery()))

    assert first == second, (
        f"seed {seed} produced two different interleavings, so a failure found "
        "under it could not be replayed"
    )


def test_ordering_ids_are_dense_within_one_delivery_under_every_schedule() -> None:
    """§9's guarantee, over generated schedules rather than chosen instants."""
    for seed in SEEDS:
        events = run_seeded(seed, _one_delivery())
        assert len(_by_delivery(events)) == 1, f"seed {seed}: one claim must be one publisher"
        _assert_dense_within_each_delivery(events, seed)


def test_ordering_ids_stay_dense_per_delivery_when_two_runs_overlap() -> None:
    """Two publishers on one execution, overlapping wherever the seed puts them.

    This is the case §9 carves the guarantee down to. Each publisher must still
    number its own stream densely; the two streams are allowed to collide, and
    :func:`test_ordering_ids_repeat_across_deliveries` records that they do.
    """
    for seed in SEEDS:
        events = run_seeded(seed, _two_deliveries())
        assert len(_by_delivery(events)) == 2, (
            f"seed {seed}: the duplicate run is invisible in the stream"
        )
        _assert_dense_within_each_delivery(events, seed)


def test_ordering_ids_repeat_across_deliveries() -> None:
    """The negative result that makes the grouping above load-bearing.

    If this failed -- if ids happened never to collide across publishers -- the
    per-delivery assertions would be indistinguishable from a global uniqueness
    check, and would be silently claiming more than §9 promises.
    """
    events = run_seeded(0, _two_deliveries())

    numbers = [number for group in _by_delivery(events).values() for number in group]
    assert len(set(numbers)) < len(numbers), (
        "two deliveries of one execution produced globally unique ordering "
        "ids, so this scenario is not exercising the duplicate-publisher case "
        "the guarantee is scoped against"
    )
