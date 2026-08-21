"""Loop convergence semantics.

A bounded loop has two ways to stop, and they mean opposite things:

* its feedback condition goes false, so the loop *converged*;
* it reaches ``max_iterations`` while the condition is still true, so it was
  *cut off* and whatever it was iterating toward was never reached.

Downstream nodes consume the loop's last value either way, so an execution
that cannot distinguish the two reports a successful run over a half-finished
result. These tests pin both outcomes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_LOOP_EXHAUSTED,
    KIND_LOOP_EXITED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.errors import IssueCode
from flowforge.domain.execution import ErrorKind, ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect
from flowforge.domain.workflow import Edge, LoopExhaustion, LoopPolicy, Node, Workflow
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.compiler import CompiledExecutionPlan
    from flowforge_contracts.capability import CredentialRequirement


class _Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class _Registry:
    """Minimal registry mapping node types to scripted behaviours."""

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


def _counter_nodes() -> tuple[object, object]:
    """Two nodes that increment a counter carried around the loop."""

    async def start(context: NodeContext) -> NodeResult:
        carried = context.inputs.get("carry")
        count = carried.get("count", 0) if isinstance(carried, dict) else 0
        return NodeResult.success({"count": count + 1})

    async def body(context: NodeContext) -> NodeResult:
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    return start, body


def _loop_plan(
    *, condition: str, max_iterations: int = 3, on_exhaustion: LoopExhaustion | None = None
) -> CompiledExecutionPlan:
    policy = (
        LoopPolicy(max_iterations=max_iterations)
        if on_exhaustion is None
        else LoopPolicy(max_iterations=max_iterations, on_exhaustion=on_exhaustion)
    )
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="loop",
        nodes=[
            Node(id=NodeId("start"), node_type="start", name="start"),
            Node(id=NodeId("body"), node_type="body", name="body"),
        ],
        edges=[
            Edge(id=EdgeId("start-body"), source=NodeId("start"), target=NodeId("body")),
            Edge(
                id=EdgeId("body-start"),
                source=NodeId("body"),
                target=NodeId("start"),
                input_key="carry",
                condition=condition,
                loop=policy,
            ),
        ],
    )
    return compile_workflow(workflow)


async def _run(plan: CompiledExecutionPlan) -> tuple[object, list[ExecutionEvent]]:
    start, body = _counter_nodes()
    bus = EventBus()
    events: list[ExecutionEvent] = []

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)
    state = await WorkflowExecutor(
        plan=plan,
        registry=_Registry({"start": start, "body": body}),
        bus=bus,
    ).execute()
    return state, events


def _kinds(events: Sequence[ExecutionEvent]) -> list[str]:
    return [event.kind for event in events]


async def test_loop_that_converges_succeeds() -> None:
    """Exiting because the condition went false is an ordinary success."""
    state, events = await _run(_loop_plan(condition="output.count < 2"))

    assert state.status is ExecutionStatus.SUCCEEDED
    assert KIND_LOOP_EXITED in _kinds(events)
    assert KIND_LOOP_EXHAUSTED not in _kinds(events)


async def test_exhausted_loop_defaults_to_continuing() -> None:
    """The historical default is preserved: exhaustion does not fail the run."""
    state, events = await _run(_loop_plan(condition="output.count >= 0"))

    assert state.status is ExecutionStatus.SUCCEEDED
    exhausted = [event for event in events if event.kind == KIND_LOOP_EXHAUSTED]
    assert len(exhausted) == 1
    assert exhausted[0].reason == "max_iterations_reached"


async def test_exhausted_loop_can_be_declared_a_failure() -> None:
    """An author may declare that non-convergence is an error."""
    state, events = await _run(
        _loop_plan(condition="output.count >= 0", on_exhaustion=LoopExhaustion.FAIL)
    )

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "body-start" in state.error.message
    assert "3" in state.error.message
    exhausted = [event for event in events if event.kind == KIND_LOOP_EXHAUSTED]
    assert len(exhausted) == 1
    assert exhausted[0].reason == "max_iterations_reached"


async def test_failing_exhaustion_does_not_run_downstream_nodes() -> None:
    """The point of failing is that a half-converged value is not consumed."""

    async def start(context: NodeContext) -> NodeResult:
        carried = context.inputs.get("carry")
        count = carried.get("count", 0) if isinstance(carried, dict) else 0
        return NodeResult.success({"count": count + 1})

    async def body(context: NodeContext) -> NodeResult:
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    consumed: list[object] = []

    async def sink(context: NodeContext) -> NodeResult:
        consumed.append(context.inputs)
        return NodeResult.success()

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="loop-with-sink",
        nodes=[
            Node(id=NodeId("start"), node_type="start", name="start"),
            Node(id=NodeId("body"), node_type="body", name="body"),
            Node(id=NodeId("sink"), node_type="sink", name="sink"),
        ],
        edges=[
            Edge(id=EdgeId("start-body"), source=NodeId("start"), target=NodeId("body")),
            Edge(id=EdgeId("body-sink"), source=NodeId("body"), target=NodeId("sink")),
            Edge(
                id=EdgeId("body-start"),
                source=NodeId("body"),
                target=NodeId("start"),
                input_key="carry",
                condition="output.count >= 0",
                loop=LoopPolicy(max_iterations=2, on_exhaustion=LoopExhaustion.FAIL),
            ),
        ],
    )
    bus = EventBus()
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"start": start, "body": body, "sink": sink}),
        bus=bus,
    ).execute()

    assert state.status is ExecutionStatus.FAILED
    assert state.nodes[NodeId("sink")].status is not NodeStatus.SUCCEEDED
    assert consumed == []


def test_loop_exhaustion_policy_round_trips_through_validation() -> None:
    """The declared policy survives workflow construction."""
    plan = _loop_plan(condition="output.count >= 0", on_exhaustion=LoopExhaustion.FAIL)
    loop = next(iter(plan.loops))
    assert loop.edge.on_exhaustion is LoopExhaustion.FAIL


def test_unknown_exhaustion_value_is_rejected() -> None:
    """Only the declared vocabulary is accepted."""
    with pytest.raises(ValueError, match="on_exhaustion"):
        LoopPolicy(max_iterations=2, on_exhaustion="explode")  # type: ignore[arg-type]


def test_issue_code_vocabulary_contains_loop_not_converged() -> None:
    """The failure is reported under a stable, documented code."""
    assert IssueCode.LOOP_NOT_CONVERGED.value == "loop_not_converged"
