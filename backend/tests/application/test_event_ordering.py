"""Ordering identity of published execution events.

``schedule_sequence`` is the durable high-water mark of emitted event
ordering: it is persisted before each event reaches a subscriber, and a
resumed executor starts numbering after the value it restored. Consumers use
it to order and de-duplicate a stream that is delivered at least once.

That only works if the number is an actual sequence -- unique, strictly
increasing in publish order, and never reused after a crash. Two things could
break it. Nodes in one batch run concurrently and each publishes, so an
increment that is not serialised with its publish would hand two events the
same id. And a resumed run continues numbering from a restored mark, so a
mark that lags what was already emitted would replay ids that are already in
the stream.

These tests attack both, with fan-out wide enough that a missing lock shows up
rather than hides.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import EventBus, ExecutionEvent
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge_contracts.capability import CredentialRequirement

FAN_OUT = 24
"""Wide enough that an unserialised increment collides, not so wide it crawls."""


class _Runner:
    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class _Registry:
    def __init__(self, runners: dict[str, object]) -> None:
        self._runners = {key: _Runner(value) for key, value in runners.items()}

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        return ()

    def effect(self, node_type: str) -> NodeEffect:
        return NodeEffect.PURE


async def _scrambled(context: NodeContext) -> NodeResult:
    """Yield a varying number of times so completion order is not authoring order."""
    for _ in range(hash(context.node_id) % 5):
        await asyncio.sleep(0)
    return NodeResult.success({"ok": True})


def _fan_out_workflow(*, failing: str | None = None) -> Workflow:
    nodes = [Node(id=NodeId("root"), node_type="scrambled", name="root")]
    edges = []
    for index in range(FAN_OUT):
        node_id = f"leaf{index}"
        node_type = "boom" if node_id == failing else "scrambled"
        nodes.append(Node(id=NodeId(node_id), node_type=node_type, name=node_id))
        edges.append(
            Edge(id=EdgeId(f"root-{node_id}"), source=NodeId("root"), target=NodeId(node_id))
        )
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="fan-out",
        nodes=nodes,
        edges=edges,
    )


async def _run(
    workflow: Workflow,
    *,
    resume_from: ExecutionState | None = None,
    execution_id: ExecutionId | None = None,
    durable: list[ExecutionState] | None = None,
) -> tuple[ExecutionState, list[ExecutionEvent]]:
    """Run ``workflow``, wiring both checkpoint hooks the way the scheduler does.

    ``durable`` collects every state handed to those hooks, which is what a
    worker would have persisted and a later worker would resume from.
    """

    async def boom(context: NodeContext) -> NodeResult:
        raise RuntimeError("scripted failure")

    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    async def checkpoint(state: ExecutionState) -> None:
        # Yield the way a real durable write does. Without a suspension point
        # here the publish path never interleaves, and a test that cannot
        # interleave cannot detect an unserialised increment -- verified by
        # removing the executor's publish lock and watching this suite fail.
        await asyncio.sleep(0)
        if durable is not None:
            durable.append(state)

    bus.subscribe(handler)
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"scrambled": _scrambled, "boom": boom}),
        bus=bus,
    ).execute(
        execution_id=execution_id,
        resume_from=resume_from,
        on_checkpoint=checkpoint,
        on_sequence_checkpoint=checkpoint,
    )
    return state, events


def _sequences(events: Sequence[ExecutionEvent]) -> list[int]:
    numbers = [event.schedule_sequence for event in events]
    assert all(number is not None for number in numbers), (
        "every published event must carry an ordering id"
    )
    return [number for number in numbers if number is not None]


async def test_concurrent_nodes_never_share_an_ordering_id() -> None:
    """A wide batch publishes from many coroutines at once."""
    state, events = await _run(_fan_out_workflow())

    assert state.status is ExecutionStatus.SUCCEEDED
    sequences = _sequences(events)
    assert len(sequences) > FAN_OUT, "the fan-out should have produced many events"
    assert len(set(sequences)) == len(sequences), (
        "two events were published with the same ordering id; a consumer "
        "de-duplicating on it would silently drop one"
    )


async def test_ordering_ids_are_gap_free_and_increase_in_publish_order() -> None:
    """Subscriber order and ordering id must agree, with nothing skipped."""
    _state, events = await _run(_fan_out_workflow())

    sequences = _sequences(events)
    assert sequences == sorted(sequences), (
        f"events reached the subscriber out of ordering-id order: {sequences}"
    )
    assert sequences == list(range(1, len(sequences) + 1)), (
        "ordering ids are not a dense sequence starting at 1; a consumer "
        f"waiting on a missing id would stall. got {sequences}"
    )


async def test_a_resumed_run_never_reuses_an_ordering_id() -> None:
    """The mark restored on resume must be ahead of everything already emitted.

    The resume source is the last state the sequence-checkpoint hook was given,
    which is exactly what the scheduler persists: that hook runs *before* each
    publish, so the mark it stores already covers the event about to go out.
    """
    workflow = _fan_out_workflow(failing="leaf7")
    execution_id = ExecutionId(uuid4())
    persisted: list[ExecutionState] = []

    first_state, first_events = await _run(workflow, execution_id=execution_id, durable=persisted)
    assert first_state.status is ExecutionStatus.FAILED

    resumable = next(
        state for state in reversed(persisted) if state.status is ExecutionStatus.RUNNING
    )
    _second_state, second_events = await _run(
        workflow,
        resume_from=resumable,
        execution_id=execution_id,
    )

    first = _sequences(first_events)
    second = _sequences(second_events)
    assert second, "the resumed run must publish something"
    assert min(second) > max(first), (
        "a resumed run re-issued ordering ids the first run had already "
        f"emitted: first ended at {max(first)}, resume began at {min(second)}"
    )


async def test_the_state_high_water_mark_covers_every_event_emitted() -> None:
    """The persisted mark must not lag the stream it is meant to fence.

    A mark behind the last emitted id is what lets a resumed run replay ids
    that are already in the stream.
    """
    state, events = await _run(_fan_out_workflow())

    assert state.schedule_sequence >= max(_sequences(events)), (
        f"state records {state.schedule_sequence} but "
        f"{max(_sequences(events))} was already published"
    )


@pytest.mark.parametrize("width", [1, 2, 8, FAN_OUT])
async def test_density_holds_at_every_fan_out_width(width: int) -> None:
    """The invariant is a property of the publisher, not of one graph shape."""
    global FAN_OUT
    original, FAN_OUT = FAN_OUT, width
    try:
        _state, events = await _run(_fan_out_workflow())
    finally:
        FAN_OUT = original

    sequences = _sequences(events)
    assert sequences == list(range(1, len(sequences) + 1))
