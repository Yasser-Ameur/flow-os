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

Three things make those interleavings reachable at all:

* A durable write suspends. ``InMemoryCheckpointStore`` does not, and a
  publish path that never suspends cannot interleave, so the checkpoint hook
  is wrapped in one that yields the way a real store does.
* The second scenario claims with a window that has already elapsed, so the
  run loses its lease at whatever point the schedule puts the loss. That is
  §9's own example, with the timing generated instead of chosen.
* Every scenario's workers share one checkpoint store, because a deployment
  has one. Handing each worker its own would leave
  ``Scheduler._ordering_floor`` reading an empty store and returning 0 on
  every call, so the high-water mark would be bypassed by the fixture rather
  than tested by it.

The three scenarios are not equally sharp, and it is worth being plain about
which is doing work. ``_one_delivery`` runs one executor, whose publishes are
serialised by a single lock, so its density holds under every schedule by
construction -- it is a guard on that lock, not a search. ``_two_deliveries``
puts two executors on one execution, where the lock is per-executor and the
lease decides who may write. ``_redelivered`` is the only one that reaches the
ordering floor, because the floor is unreadable until some delivery has
finished writing a mark.

Seed count: 48, chosen as a time budget and not as a saturation point. 48 seeds
reach 44 distinct orderings of this workflow's publish stream, against exactly
one for a stock FIFO loop, and the count is still climbing at 48 (12 seeds give
12, 24 give 22, 36 give 33) -- so more seeds would explore more, and the
ceiling is only that the module has to stay affordable in a gate people run on
every commit. It costs about fourteen seconds as it stands, most of it in the
replay check, which runs every scenario twice per seed. A suite nobody waits
for is a suite nobody runs. Raise ``SEEDS`` when hunting.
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
    from collections.abc import Callable, Coroutine, Sequence
    from typing import Any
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

    async def mark_sequence(self, checkpoint: ExecutionCheckpoint) -> None:
        await asyncio.sleep(0)
        await self._inner.mark_sequence(checkpoint)

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        await asyncio.sleep(0)
        return await self._inner.get(execution_id)

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        await asyncio.sleep(0)
        return await self._inner.ordering_floor(execution_id)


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


def _scheduler(
    queue: MemoryJobQueue,
    workflow: Workflow,
    bus: EventBus,
    checkpoints: _SuspendingCheckpoints,
) -> Scheduler:
    """Build a worker against a caller-supplied store.

    The store is a parameter because a deployment has one, and two workers on
    one execution reach the same one. Giving each worker a private store would
    make `Scheduler._ordering_floor` read an empty store and return 0 every
    time -- so the high-water mark this module is about would be bypassed by
    the fixture rather than exercised by it.
    """
    return Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(),
        bus=bus,
        checkpoints=checkpoints,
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
    worker = _scheduler(queue, workflow, bus, _SuspendingCheckpoints())
    await worker.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))
    await worker.run_one()
    return events


async def _two_deliveries() -> list[ExecutionEvent]:
    """Two workers on one ``execution_id``, overlapping wherever the seed says.

    Both reach one store, as they would in a deployment. That the two streams
    still both number from 1 is not the fixture bypassing the floor: the second
    worker claims before the first has written anything it was still allowed to
    write, so the floor it reads is legitimately 0. Which of them may write at
    all is the lease's decision, not the number's -- `_save_checkpoint` skips a
    worker that no longer `owns` the job -- so this scenario also covers the
    fence. `_redelivered` below is the case where the mark is already there.
    """
    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)
    workflow = _workflow()
    queue = _ElapsedWindowQueue()
    checkpoints = _SuspendingCheckpoints()
    first = _scheduler(queue, workflow, bus, checkpoints)
    second = _scheduler(queue, workflow, bus, checkpoints)
    await first.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))
    await asyncio.gather(first.run_one(), second.run_one())
    return events


async def _redelivered() -> list[ExecutionEvent]:
    """One execution delivered twice in succession, sharing one store.

    At-least-once means a job that already ran can arrive again. The second
    delivery does not resume -- it runs the workflow from the start -- so its
    executor would renumber from 1 over ids the first delivery already used if
    nothing stopped it. What stops it is `Scheduler._ordering_floor` reading
    the mark the first delivery left behind, which is reachable only once a
    completed delivery has actually written one.
    """
    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)
    workflow = _workflow()
    queue = MemoryJobQueue()
    checkpoints = _SuspendingCheckpoints()
    execution = ExecutionId(uuid4())
    first = _scheduler(queue, workflow, bus, checkpoints)
    await first.submit(workflow_id=workflow.id, execution_id=execution)
    await first.run_one()
    second = _scheduler(queue, workflow, bus, checkpoints)
    await second.submit(workflow_id=workflow.id, execution_id=execution)
    await second.run_one()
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
    # Three quarters, against 44 of 48 measured. A floor far below the observed
    # value would only catch a shuffle that died outright; a regression that
    # left it permuting one short slice would still clear it and go unnoticed.
    assert len(distinct) >= 3 * len(SEEDS) // 4, (
        f"{len(SEEDS)} seeds produced only {len(distinct)} distinct orderings "
        "of the executor's publishes; the shuffle is not reaching the code "
        "under test and every invariant asserted here is vacuous"
    )


@pytest.mark.parametrize("scenario", [_one_delivery, _two_deliveries, _redelivered])
def test_every_seed_replays_its_interleaving_exactly(
    scenario: Callable[[], Coroutine[Any, Any, list[ExecutionEvent]]],
) -> None:
    """The seed is the reproducer; a seed that does not replay is a flake report.

    Every failure message below tells the reader to re-run under
    `ShuffledLoop(seed)`. That instruction is only true if replay holds for the
    scenario that failed and for the seed that failed, so it is checked over
    all of `SEEDS` and over every scenario rather than a sample of either --
    two deliveries add a second layer of scheduling through `asyncio.gather`,
    which is exactly where replay would be lost if it were going to be.
    """
    for seed in SEEDS:
        first = _trace(run_seeded(seed, scenario()))
        second = _trace(run_seeded(seed, scenario()))

        assert first == second, (
            f"seed {seed} produced two different interleavings of "
            f"{scenario.__name__}, so a failure found under it could not be "
            "replayed"
        )


def test_ordering_ids_are_dense_within_one_delivery_under_every_schedule() -> None:
    """§9's guarantee for a single publisher, over generated schedules.

    Honest about what this costs and buys: one executor holds
    `WorkflowExecutor._publish_lock` across the increment, the durable write
    and the subscriber dispatch, so density here is serialised by that lock and
    no schedule can break it. Running 48 seeds therefore asserts nothing that
    one seed would not. It is kept as the guard on that lock -- narrowing its
    critical section, or dropping it for a finer one, would show up here and
    nowhere else in this suite -- and as the control for the two-publisher case
    below, where the lock is per-executor and stops being sufficient.
    """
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


def test_a_redelivered_run_numbers_above_the_marks_already_recorded() -> None:
    """§9's "ordering ids never regress", which needs a mark to already exist.

    The overlap case above cannot reach this: both workers are numbering from
    the same empty store. Here the first delivery finishes and leaves its mark,
    so the second reads a real floor and must start above it -- the one place
    in this suite where `Scheduler._ordering_floor` decides the answer, and
    unlike the density checks it is not held up by any lock.

    A regression that dropped the floor read is not subtle here: the second
    delivery would restart at 1 and collide with every id the first recorded.
    """
    for seed in SEEDS:
        events = run_seeded(seed, _redelivered())
        grouped = _by_delivery(events)
        assert len(grouped) == 2, (
            f"seed {seed}: the redelivery is invisible in the stream, so "
            "nothing below is being tested"
        )
        _assert_dense_within_each_delivery(events, seed)

        earlier, later = grouped.values()
        assert min(later) > max(earlier), (
            f"seed {seed}: the redelivered run numbered from {min(later)}, at "
            f"or below the {max(earlier)} the first delivery had already "
            f"recorded, so ordering ids regressed across deliveries; re-run "
            f"with ShuffledLoop({seed}) to replay it"
        )
