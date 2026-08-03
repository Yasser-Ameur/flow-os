"""Tests for the workflow aggregate and its structural validation."""

from __future__ import annotations

from itertools import pairwise
from uuid import uuid4

import pytest

from flowforge.domain.errors import IssueCode, IssueSeverity, WorkflowValidationError
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, Node, Workflow


def _node(node_id: str, *, node_type: str = "core.noop", name: str | None = None) -> Node:
    return Node(id=NodeId(node_id), node_type=node_type, name=name or f"Node {node_id}")


def _edge(edge_id: str, source: str, target: str) -> Edge:
    return Edge(id=EdgeId(edge_id), source=NodeId(source), target=NodeId(target))


def _workflow_id() -> WorkflowId:
    return WorkflowId(uuid4())


def _chain(*node_ids: str) -> list[Edge]:
    return [
        _edge(f"e{index}", source, target)
        for index, (source, target) in enumerate(pairwise(node_ids))
    ]


def test_create_builds_a_valid_chain() -> None:
    nodes = [_node("a"), _node("b"), _node("c")]
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="Chain", nodes=nodes, edges=_chain("a", "b", "c")
    )

    assert workflow.version == 1
    assert set(workflow.nodes) == {"a", "b", "c"}
    assert len(workflow.edges) == 2
    assert workflow.description is None
    assert workflow.default_retry_policy is None
    assert workflow.default_timeout_policy is None
    assert workflow.validate() == ()


def test_create_accepts_single_node_without_edges() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="Lonely", nodes=[_node("a")], edges=[]
    )
    assert list(workflow.nodes) == ["a"]
    assert workflow.edges == ()


def test_create_applies_default_policies() -> None:
    retry = RetryPolicy(max_attempts=3)
    timeout = TimeoutPolicy(timeout_seconds=5.0)
    workflow = Workflow.create(
        workflow_id=_workflow_id(),
        name="Policies",
        nodes=[_node("a")],
        edges=[],
        default_retry_policy=retry,
        default_timeout_policy=timeout,
    )
    assert workflow.default_retry_policy is retry
    assert workflow.default_timeout_policy is timeout


def test_create_accepts_node_overrides() -> None:
    retry = RetryPolicy(max_attempts=5)
    node = Node(id=NodeId("a"), node_type="core.noop", name="Override", retry_policy=retry)
    workflow = Workflow.create(workflow_id=_workflow_id(), name="Override", nodes=[node], edges=[])
    assert workflow.nodes["a"].retry_policy is retry


def test_create_rejects_duplicate_node_id() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="Dup",
            nodes=[_node("a"), _node("a")],
            edges=[],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.DUPLICATE_NODE}


def test_create_rejects_unknown_source_node() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="Unknown",
            nodes=[_node("a")],
            edges=[_edge("e1", "ghost", "a")],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.UNKNOWN_NODE}


def test_create_rejects_unknown_target_node() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="Unknown",
            nodes=[_node("a")],
            edges=[_edge("e1", "a", "ghost")],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.UNKNOWN_NODE}


def test_create_rejects_self_loop() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="Loop",
            nodes=[_node("a")],
            edges=[_edge("e1", "a", "a")],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.SELF_LOOP}


def test_create_rejects_duplicate_edge() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="DupEdge",
            nodes=[_node("a"), _node("b")],
            edges=[_edge("e1", "a", "b"), _edge("e2", "a", "b")],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.DUPLICATE_EDGE}


def test_create_rejects_duplicate_edge_id() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="DupEdgeId",
            nodes=[_node("a"), _node("b"), _node("c")],
            edges=[_edge("e1", "a", "b"), _edge("e1", "b", "c")],
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.DUPLICATE_EDGE_ID}


def test_create_rejects_cycle() -> None:
    nodes = [_node("a"), _node("b")]
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="Cycle",
            nodes=nodes,
            edges=[_edge("e1", "a", "b"), _edge("e2", "b", "a")],
        )
    codes = {issue.code for issue in excinfo.value.issues}
    assert IssueCode.CYCLE in codes
    assert IssueCode.NO_ENTRY_POINT in codes


def test_create_rejects_workflow_without_entry_point() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(),
            name="NoEntry",
            nodes=[_node("a"), _node("b")],
            edges=[_edge("e1", "a", "b"), _edge("e2", "b", "a")],
        )
    codes = {issue.code for issue in excinfo.value.issues}
    assert IssueCode.NO_ENTRY_POINT in codes
    assert IssueCode.CYCLE in codes


def test_create_rejects_empty_nodes() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(workflow_id=_workflow_id(), name="Empty", nodes=[], edges=[])
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.EMPTY_WORKFLOW}


def test_create_rejects_blank_workflow_name() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(workflow_id=_workflow_id(), name="  ", nodes=[_node("a")], edges=[])
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.EMPTY_WORKFLOW_NAME}


def test_create_rejects_blank_node_name() -> None:
    node = Node(id=NodeId("a"), node_type="core.noop", name="   ")
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(workflow_id=_workflow_id(), name="Blank", nodes=[node], edges=[])
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.EMPTY_NODE_NAME}


def test_create_rejects_blank_node_type() -> None:
    node = Node(id=NodeId("a"), node_type="", name="Blank")
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(workflow_id=_workflow_id(), name="Blank", nodes=[node], edges=[])
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.INVALID_NODE_TYPE}


def test_create_rejects_zero_version() -> None:
    with pytest.raises(WorkflowValidationError) as excinfo:
        Workflow.create(
            workflow_id=_workflow_id(), name="Version", nodes=[_node("a")], edges=[], version=0
        )
    assert {issue.code for issue in excinfo.value.issues} == {IssueCode.INVALID_VERSION}


def test_validate_reports_detached_nodes_in_cycle_component() -> None:
    nodes = [_node("a"), _node("b"), _node("c"), _node("d")]
    edges = [_edge("e1", "a", "b"), _edge("e2", "c", "d"), _edge("e3", "d", "c")]
    issues = Workflow(
        id=_workflow_id(),
        name="Detached",
        version=1,
        nodes={node.id: node for node in nodes},
        edges=tuple(edges),
    ).validate()
    detached = [issue for issue in issues if issue.code is IssueCode.DETACHED_NODE]
    assert len(detached) == 2
    assert all(issue.severity == IssueSeverity.WARNING for issue in detached)
    assert {issue.node_id for issue in detached} == {NodeId("c"), NodeId("d")}


def test_validate_collects_multiple_issues() -> None:
    nodes = [_node("a"), _node("b")]
    workflow = Workflow(
        id=_workflow_id(),
        name="",
        version=0,
        nodes={node.id: node for node in nodes},
        edges=(_edge("e1", "a", "b"),),
    )
    codes = {issue.code for issue in workflow.validate()}
    assert IssueCode.EMPTY_WORKFLOW_NAME in codes
    assert IssueCode.INVALID_VERSION in codes


def test_nodes_mapping_is_read_only() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="ReadOnly", nodes=[_node("a")], edges=[]
    )
    with pytest.raises(TypeError):
        workflow.nodes["b"] = _node("b")  # type: ignore[index]


def test_node_config_is_read_only() -> None:
    node = Node(id=NodeId("a"), node_type="core.noop", name="Config", config={"x": 1})
    with pytest.raises(TypeError):
        node.config["y"] = 2  # type: ignore[index]
    assert dict(node.config) == {"x": 1}


def test_edges_are_normalized_to_tuple() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(),
        name="Tuple",
        nodes=[_node("a"), _node("b")],
        edges=_chain("a", "b"),
    )
    assert isinstance(workflow.edges, tuple)


def test_next_version_increments() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="Versions", nodes=[_node("a")], edges=[]
    )
    assert workflow.next_version().version == 2
    assert workflow.version == 1


def test_with_version_overrides() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="Versions", nodes=[_node("a")], edges=[]
    )
    assert workflow.with_version(7).version == 7


def test_webhook_secret_survives_creation_and_versioning() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(),
        name="Webhook",
        nodes=[_node("a")],
        edges=[],
        webhook_secret="top-secret",
    )

    assert workflow.webhook_secret == "top-secret"
    assert workflow.next_version().webhook_secret == "top-secret"
    assert workflow.with_version(3).webhook_secret == "top-secret"


def test_webhook_secret_defaults_to_none() -> None:
    workflow = Workflow.create(
        workflow_id=_workflow_id(), name="Plain", nodes=[_node("a")], edges=[]
    )

    assert workflow.webhook_secret is None


def test_validation_error_message_includes_issue() -> None:
    with pytest.raises(WorkflowValidationError, match="workflow validation failed"):
        Workflow.create(workflow_id=_workflow_id(), name="Empty", nodes=[], edges=[])


def test_node_defaults() -> None:
    node = Node(id=NodeId("a"), node_type="core.noop", name="Default")
    assert node.config == {}
    assert node.retry_policy is None
    assert node.timeout_policy is None


def test_edge_defaults() -> None:
    edge = Edge(id=EdgeId("e1"), source=NodeId("a"), target=NodeId("b"))
    assert edge.condition is None
    assert edge.data_key is None
