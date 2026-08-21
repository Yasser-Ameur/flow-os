"""What the ordering guarantee means when one execution has two publishers.

``schedule_sequence`` is dense, unique, and strictly increasing -- for one
executor. The existing ordering suite proves exactly that, with one executor.

The queue is allowed to put two of them on one ``execution_id``: a job
outliving its visibility window is delivered again, both workers run the same
execution, and both publish to the same bus. Each numbers its own events
correctly and neither can see the other's, so the *stream* for that execution
carries two interleaved sequences. Ordering ids repeat, and read in publish
order they go backwards.

That is not a scope the guarantee ever covered, and it cannot be: making one
sequence out of two live publishers would mean allocating every id through the
shared store. What it does mean is that "ordering id" alone is not an address.
An event has to say which run emitted it, or a consumer holding a
per-publisher guarantee has no way to tell the publishers apart -- and
de-duplicating on ``(execution_id, schedule_sequence)``, which the ids invite,
drops real events.

These tests pin the guarantee at the scope it actually holds, and pin that the
scope is visible in the stream.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from flowforge.application.events import (
    KIND_JOB_STARTED,
    KIND_JOB_SUCCEEDED,
    EventBus,
    ExecutionEvent,
    event_from_record,
    event_to_record,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import InMemoryCheckpointStore
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence


class _Gate:
    def __init__(self, *, open_now: bool = False) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if open_now:
            self.release.set()

    async def run(self, context: NodeContext) -> NodeResult:
        self.entered.set()
        await self.release.wait()
        return NodeResult.success({"ok": True})


class _Fast:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})


class _Registry:
    def __init__(self, gate: _Gate) -> None:
        self._gate = gate

    def get(self, node_type: str) -> object:
        return _Fast() if node_type == "fast" else self._gate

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
        name="two step",
        nodes=[
            Node(id=NodeId("first"), node_type="fast", name="first"),
            Node(id=NodeId("second"), node_type="gated", name="second"),
        ],
        edges=[Edge(id=EdgeId("first-second"), source=NodeId("first"), target=NodeId("second"))],
    )


def _elapse_visibility(queue: MemoryJobQueue) -> None:
    past = datetime.now(UTC) - timedelta(seconds=1)
    queue._claims = {job_id: (job, past) for job_id, (job, _) in queue._claims.items()}


class _Stream:
    """Everything a consumer of one execution's events would see."""

    def __init__(self, bus: EventBus) -> None:
        self.events: list[ExecutionEvent] = []
        bus.subscribe(self._handle)

    async def _handle(self, event: ExecutionEvent) -> None:
        self.events.append(event)

    def by_delivery(self) -> dict[UUID | None, list[ExecutionEvent]]:
        grouped: dict[UUID | None, list[ExecutionEvent]] = defaultdict(list)
        for event in self.events:
            grouped[event.delivery_id].append(event)
        return dict(grouped)


async def _two_workers_on_one_execution() -> _Stream:
    """Worker A is overtaken mid-run; both run to completion on one bus."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    checkpoints = InMemoryCheckpointStore()
    bus = EventBus()
    stream = _Stream(bus)

    gate_a = _Gate()
    worker_a = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate_a),
        bus=bus,
        checkpoints=checkpoints,
    )
    await worker_a.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))
    run_a = asyncio.create_task(worker_a.run_one())
    await asyncio.wait_for(gate_a.entered.wait(), timeout=2)

    _elapse_visibility(queue)
    gate_b = _Gate()
    worker_b = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(gate_b),
        bus=bus,
        checkpoints=checkpoints,
    )
    run_b = asyncio.create_task(worker_b.run_one())
    await asyncio.wait_for(gate_b.entered.wait(), timeout=2)

    gate_a.release.set()  # the overtaken worker finishes while B is still going
    await asyncio.wait_for(run_a, timeout=2)
    gate_b.release.set()
    await asyncio.wait_for(run_b, timeout=2)
    return stream


async def test_every_event_names_the_run_that_published_it() -> None:
    """Without it a per-publisher guarantee has no publisher to attach to."""
    stream = await _two_workers_on_one_execution()

    assert stream.events, "no events were published at all"
    unattributed = [event.kind for event in stream.events if event.delivery_id is None]
    assert unattributed == [], (
        f"events reached the stream with no publisher identity: {unattributed}"
    )


async def test_two_deliveries_of_one_execution_are_distinguishable() -> None:
    """The duplicate is the contract; being unable to see it is not."""
    stream = await _two_workers_on_one_execution()

    grouped = stream.by_delivery()
    assert len(grouped) == 2, (
        "two workers ran one execution and the stream shows "
        f"{len(grouped)} publisher(s); the duplicate run is invisible"
    )


async def test_ordering_ids_are_dense_and_increasing_within_a_delivery() -> None:
    """The guarantee, at the scope it actually holds."""
    stream = await _two_workers_on_one_execution()

    for delivery, events in stream.by_delivery().items():
        numbered = [
            event.schedule_sequence for event in events if event.schedule_sequence is not None
        ]
        assert numbered, f"delivery {delivery} published no numbered events"
        assert numbered == sorted(numbered), f"delivery {delivery} published ids out of order"
        assert len(set(numbered)) == len(numbered), f"delivery {delivery} reused an ordering id"
        assert numbered == list(range(numbered[0], numbered[0] + len(numbered))), (
            f"delivery {delivery} left a gap in its ordering ids: {numbered}"
        )


async def test_job_events_are_outside_the_ordering_sequence() -> None:
    """Classification: ``job.*`` describes the claim, not the execution stream.

    The scheduler publishes them around the executor's run and they carry no
    ordering id, so a consumer places them by their delivery and their arrival,
    not by the sequence. Recorded here so the absence reads as a decision.
    """
    stream = await _two_workers_on_one_execution()

    job_events = [event for event in stream.events if event.kind.startswith("job.")]
    assert job_events, "the run published no job events at all"
    assert all(event.schedule_sequence is None for event in job_events)
    assert all(event.delivery_id is not None for event in job_events)


async def test_ordering_ids_alone_do_not_identify_an_event() -> None:
    """The negative result, recorded so nobody de-duplicates on them.

    Two live publishers cannot share one counter without allocating every id
    through the shared store. The ids therefore repeat across deliveries, and
    only ``(delivery_id, schedule_sequence)`` -- or ``event_id`` -- addresses
    one event.
    """
    stream = await _two_workers_on_one_execution()

    numbered = [event for event in stream.events if event.schedule_sequence is not None]
    marks = [event.schedule_sequence for event in numbered]
    scoped = {(event.delivery_id, event.schedule_sequence) for event in numbered}
    ids = {event.event_id for event in stream.events}

    assert len(set(marks)) < len(marks), (
        "this run happened not to collide; the test no longer covers the case it exists for"
    )
    assert len(scoped) == len(numbered), "an ordering id repeated within one delivery"
    assert len(ids) == len(stream.events), "event ids are the last unique address and they repeated"


async def test_the_job_events_share_the_delivery_of_the_run_they_describe() -> None:
    """``job.*`` and ``execution.*`` for one claim are one story."""
    queue = MemoryJobQueue()
    workflow = _workflow()
    bus = EventBus()
    stream = _Stream(bus)
    worker = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(_Gate(open_now=True)),
        bus=bus,
    )
    await worker.submit(workflow_id=workflow.id, execution_id=ExecutionId(uuid4()))

    assert await worker.run_one() is True

    deliveries = {event.delivery_id for event in stream.events}
    assert len(deliveries) == 1, (
        f"one claim produced {len(deliveries)} publisher identities: "
        f"{[(e.kind, e.delivery_id) for e in stream.events]}"
    )
    kinds = [event.kind for event in stream.events]
    assert KIND_JOB_STARTED in kinds
    assert KIND_JOB_SUCCEEDED in kinds


def test_history_written_before_the_field_existed_still_reads() -> None:
    """Retained event history predates the field and must not fail to load.

    The record is JSON on an existing row, not a column, so there is nothing to
    migrate -- but a reader that assumed the key was there would break replay
    for every execution recorded before today.
    """
    record = {
        "event_id": str(uuid4()),
        "kind": KIND_JOB_STARTED,
        "execution_id": str(uuid4()),
        "workflow_id": str(uuid4()),
        "timestamp": "2026-01-01T00:00:00+00:00",
        "schedule_sequence": 2,
    }

    restored = event_from_record(record)

    assert restored.delivery_id is None
    assert restored.schedule_sequence == 2


async def test_the_publisher_survives_a_record_round_trip() -> None:
    """Replayed history has to carry it too, or replay loses the distinction."""
    delivery_id = uuid4()
    event = ExecutionEvent(
        kind=KIND_JOB_STARTED,
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        schedule_sequence=4,
        delivery_id=delivery_id,
    )

    restored = event_from_record(event_to_record(event))

    assert restored.delivery_id == delivery_id
