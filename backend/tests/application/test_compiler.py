"""Tests for workflow compilation into executable plans."""

from __future__ import annotations

from types import MappingProxyType
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, Node, Workflow


def _node(
    node_id: str,
    node_type: str = "core.noop",
    *,
    retry_policy: RetryPolicy | None = None,
    timeout_policy: TimeoutPolicy | None = None,
    **config: object,
) -> Node:
    return Node(
        id=NodeId(node_id),
        node_type=node_type,
        name=f"node {node_id}",
        config=config,
        retry_policy=retry_policy,
        timeout_policy=timeout_policy,
    )


def _edge(source: str, target: str, **kwargs: object) -> Edge:
    return Edge(
        id=EdgeId(f"{source}-{target}"),
        source=NodeId(source),
        target=NodeId(target),
        **kwargs,
    )


def _workflow(*, nodes: list[Node], edges: list[Edge], **kwargs: object) -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="plan",
        nodes=nodes,
        edges=edges,
        **kwargs,
    )


def test_compile_preserves_node_metadata() -> None:
    plan = compile_workflow(
        _workflow(
            nodes=[
                _node("a", "core.set", greeting="hi"),
                _node("b", "core.noop"),
            ],
            edges=[_edge("a", "b")],
        )
    )
    node = plan.nodes[NodeId("a")]
    assert node.node_type == "core.set"
    assert node.name == "node a"
    assert dict(node.config) == {"greeting": "hi"}
    assert node.retry_policy is None
    assert node.timeout_policy is None


def test_compile_preserves_edge_data() -> None:
    plan = compile_workflow(
        _workflow(
            nodes=[_node("a"), _node("b")],
            edges=[_edge("a", "b", condition="{{ ok == true }}", data_key="result")],
        )
    )
    edge = plan.outgoing_edges(NodeId("a"))[0]
    assert edge.target == NodeId("b")
    assert edge.condition == "{{ ok == true }}"
    assert edge.data_key == "result"
    assert plan.incoming_edges(NodeId("b")) == (edge,)


def test_compile_resolves_default_policies() -> None:
    retry = RetryPolicy(max_attempts=3, backoff=BackoffStrategy.FIXED)
    timeout = TimeoutPolicy(timeout_seconds=5.0)
    override = RetryPolicy(max_attempts=7)
    plan = compile_workflow(
        _workflow(
            nodes=[_node("a"), _node("b", retry_policy=override)],
            edges=[_edge("a", "b")],
            default_retry_policy=retry,
            default_timeout_policy=timeout,
        )
    )
    assert plan.nodes[NodeId("a")].retry_policy == retry
    assert plan.nodes[NodeId("a")].timeout_policy == timeout
    assert plan.nodes[NodeId("b")].retry_policy == override
    assert plan.nodes[NodeId("b")].timeout_policy == timeout
    assert plan.default_retry_policy == retry
    assert plan.default_timeout_policy == timeout


def test_compile_batches_diamond() -> None:
    plan = compile_workflow(
        _workflow(
            nodes=[_node("a"), _node("b"), _node("c"), _node("d")],
            edges=[_edge("a", "b"), _edge("a", "c"), _edge("b", "d"), _edge("c", "d")],
        )
    )
    assert plan.batches == ((NodeId("a"),), (NodeId("b"), NodeId("c")), (NodeId("d"),))
    assert plan.entry_nodes == (NodeId("a"),)


def test_compile_no_edges_single_batch() -> None:
    plan = compile_workflow(_workflow(nodes=[_node("a"), _node("b")], edges=[]))
    assert plan.batches == (
        (
            NodeId("a"),
            NodeId("b"),
        ),
    )
    assert plan.entry_nodes == (NodeId("a"), NodeId("b"))


def test_compile_metadata() -> None:
    workflow_id = WorkflowId(uuid4())
    plan = compile_workflow(
        Workflow.create(
            workflow_id=workflow_id,
            name="my flow",
            version=4,
            nodes=[_node("a")],
            edges=[],
        )
    )
    assert plan.workflow_id == workflow_id
    assert plan.workflow_name == "my flow"
    assert plan.version == 4


def test_compile_fan_out_siblings_share_layer() -> None:
    plan = compile_workflow(
        _workflow(
            nodes=[_node("a"), _node("b"), _node("c"), _node("d")],
            edges=[_edge("a", "b"), _edge("a", "c"), _edge("b", "d")],
        )
    )
    assert plan.batches == ((NodeId("a"),), (NodeId("b"), NodeId("c")), (NodeId("d"),))


def test_plan_is_immutable() -> None:
    plan = compile_workflow(_workflow(nodes=[_node("a"), _node("b")], edges=[]))
    assert isinstance(plan.nodes, MappingProxyType)
    with pytest.raises(TypeError):
        plan.nodes[NodeId("a")] = _node("x")  # type: ignore[index]
    with pytest.raises(TypeError):
        plan.batches[0] = (NodeId("z"),)  # type: ignore[index]


def test_compile_rejects_cyclic_workflow() -> None:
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
    with pytest.raises(ValueError, match="cycle"):
        compile_workflow(cyclic)
