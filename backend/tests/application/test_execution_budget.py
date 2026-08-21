"""Wall-clock budget for a whole execution.

A node timeout bounds one node. It does not bound a graph: a loop declaring
``max_iterations=1000`` over nodes with the default 60-second timeout stays
inside every per-node budget and can still run for most of a day. A bound on
iteration *count* is not a bound on *time*, so a workflow may declare a
deadline for the run itself.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import EventBus
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.errors import IssueCode, WorkflowValidationError
from flowforge.domain.execution import ErrorKind, ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge_contracts.capability import CredentialRequirement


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


def test_negative_budget_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError) as caught:
        Workflow.create(
            workflow_id=WorkflowId(uuid4()),
            name="w",
            nodes=[Node(id=NodeId("a"), node_type="a", name="a")],
            edges=[],
            max_duration_seconds=0,
        )
    assert caught.value.issues[0].code is IssueCode.INVALID_DURATION


def test_budget_reaches_the_compiled_plan() -> None:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="w",
        nodes=[Node(id=NodeId("a"), node_type="a", name="a")],
        edges=[],
        max_duration_seconds=30,
    )
    assert compile_workflow(workflow).max_duration_seconds == 30


async def test_run_without_a_budget_is_unbounded_as_before() -> None:
    """Omitting the budget preserves the historical behaviour."""

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"v": 1})

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="w",
        nodes=[Node(id=NodeId("a"), node_type="a", name="a")],
        edges=[],
    )
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"a": a}),
        bus=EventBus(),
    ).execute()
    assert state.status is ExecutionStatus.SUCCEEDED


async def test_a_slow_loop_is_stopped_by_the_budget() -> None:
    """The bound the iteration count cannot give: wall-clock time."""
    iterations = 0

    async def start(context: NodeContext) -> NodeResult:
        return NodeResult.success({"go": True})

    async def body(context: NodeContext) -> NodeResult:
        nonlocal iterations
        iterations += 1
        await asyncio.sleep(0.02)
        return NodeResult.success({"go": True})

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="slow-loop",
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
                condition="output.go == true",
                loop=LoopPolicy(max_iterations=1000),
            ),
        ],
        max_duration_seconds=0.15,
    )
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"start": start, "body": body}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.TIMEOUT
    assert "budget" in state.error.message
    # It stopped far short of the declared 1000 iterations.
    assert 0 < iterations < 1000


async def test_budget_stops_between_batches() -> None:
    """A chain that outlives its budget fails without running the tail."""
    ran: list[str] = []

    async def slow(context: NodeContext) -> NodeResult:
        ran.append("slow")
        await asyncio.sleep(0.12)
        return NodeResult.success()

    async def tail(context: NodeContext) -> NodeResult:  # pragma: no cover - must not run
        ran.append("tail")
        return NodeResult.success()

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="chain",
        nodes=[
            Node(id=NodeId("slow"), node_type="slow", name="slow"),
            Node(id=NodeId("tail"), node_type="tail", name="tail"),
        ],
        edges=[Edge(id=EdgeId("slow-tail"), source=NodeId("slow"), target=NodeId("tail"))],
        max_duration_seconds=0.05,
    )
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"slow": slow, "tail": tail}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.TIMEOUT
    assert ran == ["slow"]
    assert state.nodes[NodeId("tail")].status is not NodeStatus.SUCCEEDED


async def test_a_generous_budget_does_not_interfere() -> None:
    """A run comfortably inside its budget is unaffected."""

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"v": 1})

    async def b(context: NodeContext) -> NodeResult:
        return NodeResult.success({"v": 2})

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="quick",
        nodes=[
            Node(id=NodeId("a"), node_type="a", name="a"),
            Node(id=NodeId("b"), node_type="b", name="b"),
        ],
        edges=[Edge(id=EdgeId("a-b"), source=NodeId("a"), target=NodeId("b"))],
        max_duration_seconds=30,
    )
    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"a": a, "b": b}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].status is NodeStatus.SUCCEEDED
