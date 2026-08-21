"""What a worker does when it discovers it no longer owns its job.

The queue fences ``ack``/``nack`` behind a lease, so a worker that stalls past
its visibility window has its acknowledgment refused rather than applied to
whoever holds the job now. That is the queue behaving correctly. It leaves the
scheduler with a question the queue cannot answer: the run already happened,
its side effects already landed, and the job is simultaneously being executed
by someone else.

Duplicate execution is the documented at-least-once contract and is not a
defect. Silently discarding the discovery that it occurred *is* -- an operator
has no way to know a workflow ran twice, and the losing worker's execution
snapshot overwrites the owner's.

These tests pin that the loss is observed and reported.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.events import (
    KIND_JOB_LEASE_LOST,
    KIND_JOB_SUCCEEDED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.ids import NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence


class _GatedRunner:
    """A node that blocks until the test releases it."""

    def __init__(self, gate: asyncio.Event, entered: asyncio.Event) -> None:
        self._gate = gate
        self._entered = entered

    async def run(self, context: NodeContext) -> NodeResult:
        self._entered.set()
        await self._gate.wait()
        return NodeResult.success()


class _Registry:
    def __init__(self, runner: object) -> None:
        self._runner = runner

    def get(self, node_type: str) -> object:
        return self._runner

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
        name="slow",
        nodes=[Node(id=NodeId("only"), node_type="slow", name="only")],
        edges=[],
    )


async def test_worker_that_loses_its_lease_mid_run_reports_it() -> None:
    """The whole race, orchestrated deterministically with no sleeping.

    Worker A claims and enters the node. Its visibility window elapses and
    worker B takes the job over. A then finishes and tries to acknowledge a job
    it no longer owns.
    """
    gate = asyncio.Event()
    entered = asyncio.Event()
    workflow = _workflow()
    queue = MemoryJobQueue()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)

    scheduler = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(_GatedRunner(gate, entered)),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    worker_a = asyncio.create_task(scheduler.run_one())
    await entered.wait()  # A is inside the node, holding the lease

    # A's visibility window elapses; worker B legitimately takes the job over.
    claimed = next(iter(queue._claims.values()))[0]
    await queue.nack(claimed)
    worker_b = await queue.claim()
    assert worker_b is not None, "the job must be reclaimable once the window elapses"

    gate.set()
    assert await worker_a is True

    kinds = [event.kind for event in events]
    assert KIND_JOB_LEASE_LOST in kinds, (
        "a worker finished a job it no longer owned and said nothing; the "
        f"duplicate execution is invisible. saw {kinds}"
    )


async def test_a_worker_that_keeps_its_lease_reports_no_loss() -> None:
    """The negative control: the ordinary path must not emit the event."""
    workflow = _workflow()
    queue = MemoryJobQueue()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)

    gate = asyncio.Event()
    gate.set()
    scheduler = Scheduler(
        queue=queue,
        provider=_Provider(workflow),
        registry=_Registry(_GatedRunner(gate, asyncio.Event())),
        bus=bus,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True

    kinds = [event.kind for event in events]
    assert KIND_JOB_SUCCEEDED in kinds
    assert KIND_JOB_LEASE_LOST not in kinds
