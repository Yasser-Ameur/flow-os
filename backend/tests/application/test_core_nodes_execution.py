"""End-to-end execution tests using the bundled core nodes and the real
entry-point registry."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.registry import EntryPointNodeRegistry

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.compiler import CompiledExecutionPlan
    from flowforge.domain.execution import ExecutionState


def _node(node_id: str, node_type: str, **config: object) -> Node:
    return Node(id=NodeId(node_id), node_type=node_type, name=f"node {node_id}", config=config)


def _edge(source: str, target: str, **kwargs: object) -> Edge:
    return Edge(
        id=EdgeId(f"{source}-{target}"), source=NodeId(source), target=NodeId(target), **kwargs
    )


def _plan(nodes: Sequence[Node], edges: Sequence[Edge]) -> CompiledExecutionPlan:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=nodes,
        edges=edges,
    )
    return compile_workflow(workflow)


async def _execute(
    nodes: Sequence[Node], edges: Sequence[Edge], **inputs: object
) -> ExecutionState:
    plan = _plan(nodes, edges)
    state = await WorkflowExecutor(
        plan=plan,
        registry=EntryPointNodeRegistry(),
    ).execute(inputs=inputs)
    assert state.status is ExecutionStatus.SUCCEEDED
    return state


async def test_constant_feeds_template() -> None:
    state = await _execute(
        [
            _node("a", "core.constant", value={"greeting": "hello"}),
            _node("b", "core.template", template="$greeting world"),
        ],
        [_edge("a", "b")],
    )
    assert state.nodes[NodeId("b")].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].output == {"text": "hello world"}


async def test_workflow_payload_reaches_condition_and_template() -> None:
    state = await _execute(
        [
            _node("a", "core.constant", value={"amount": 100}),
            _node("b", "core.condition", expression="input.amount >= workflow.threshold"),
            _node("c", "core.template", template="amount is $value.amount"),
        ],
        [_edge("a", "b"), _edge("b", "c")],
        threshold=50,
    )
    assert state.nodes[NodeId("b")].output["result"] is True
    assert state.nodes[NodeId("c")].output == {"text": "amount is 100"}


async def test_delay_node_passes_pipeline_through() -> None:
    state = await _execute(
        [
            _node("a", "core.constant", value={"v": 1}),
            _node("b", "core.delay", seconds=0),
            _node("c", "core.template", template="$v!"),
        ],
        [_edge("a", "b"), _edge("b", "c")],
    )
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].output == {"v": 1}
    assert state.nodes[NodeId("c")].output == {"text": "1!"}


async def test_fail_node_fails_the_execution() -> None:
    plan = _plan(
        [_node("a", "core.fail", message="kaboom")],
        [],
    )
    state = await WorkflowExecutor(
        plan=plan,
        registry=EntryPointNodeRegistry(),
    ).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert "kaboom" in str(state.error)
    assert state.nodes[NodeId("a")].status is NodeStatus.FAILED
