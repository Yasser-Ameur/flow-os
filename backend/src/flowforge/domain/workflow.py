"""The workflow aggregate: nodes, edges, and structural invariants.

A :class:`Workflow` is an immutable aggregate describing a directed acyclic
graph of nodes. It is the unit of versioning and validation: a workflow can
only be constructed through :meth:`Workflow.create`, which rejects any graph
that violates the documented invariants.

Nodes and edges are immutable value objects; the workflow exposes its node
mapping through a read-only proxy so the aggregate cannot be mutated after
construction.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

from flowforge.domain.errors import (
    IssueCode,
    IssueSeverity,
    ValidationIssue,
    WorkflowValidationError,
)
from flowforge.domain.graph import entry_points, find_cycles, reachable_from

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
    from flowforge.domain.policies import RetryPolicy, TimeoutPolicy

type ConfigValue = str | int | float | bool | list["ConfigValue"] | dict[str, "ConfigValue"] | None
"""Leaf and nested JSON-like values allowed inside a node configuration."""

type NodeConfig = Mapping[str, ConfigValue]
"""Configuration payload of a node, equivalent to a JSON object."""


@dataclass(frozen=True, slots=True)
class Node:
    """A single unit of work inside a workflow.

    Attributes:
        id: Unique identifier within the owning workflow.
        node_type: Registered node type key resolved by the node registry.
        name: Human-readable label.
        config: JSON-like configuration consumed by the node implementation.
        retry_policy: Per-node override of the workflow default.
        timeout_policy: Per-node override of the workflow default.
    """

    id: NodeId
    node_type: str
    name: str
    config: NodeConfig = field(default_factory=dict)
    retry_policy: RetryPolicy | None = None
    timeout_policy: TimeoutPolicy | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "config", MappingProxyType(dict(self.config)))


@dataclass(frozen=True, slots=True)
class Edge:
    """A directed connection from one node to another.

    Attributes:
        id: Unique identifier within the owning workflow.
        source: Node the edge leaves.
        target: Node the edge enters.
        condition: Optional expression evaluated by the engine to decide
            whether to follow the edge.
        data_key: Optional output key routed along the edge; when set only
            that key is forwarded to the target.
    """

    id: EdgeId
    source: NodeId
    target: NodeId
    condition: str | None = None
    data_key: str | None = None


@dataclass(frozen=True, slots=True)
class Workflow:
    """An immutable, validated workflow aggregate.

    Attributes:
        id: Stable identifier of the workflow.
        name: Human-readable name.
        version: Monotonic version; starts at ``1`` and increments with each
            published change.
        nodes: Read-only mapping of node id to node.
        edges: Ordered edges between nodes.
        description: Optional human-readable summary.
        default_retry_policy: Retry policy applied to nodes without an override.
        default_timeout_policy: Timeout policy applied to nodes without an override.
        webhook_secret: Optional shared secret that gates the public webhook
            trigger; when set, the workflow can be started by external callers
            who present the matching header value. Never serialized.
    """

    id: WorkflowId
    name: str
    version: int
    nodes: Mapping[NodeId, Node]
    edges: tuple[Edge, ...]
    description: str | None = None
    default_retry_policy: RetryPolicy | None = None
    default_timeout_policy: TimeoutPolicy | None = None
    webhook_secret: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))
        object.__setattr__(self, "edges", tuple(self.edges))

    @classmethod
    def create(
        cls,
        *,
        workflow_id: WorkflowId,
        name: str,
        nodes: Iterable[Node],
        edges: Iterable[Edge],
        version: int = 1,
        description: str | None = None,
        default_retry_policy: RetryPolicy | None = None,
        default_timeout_policy: TimeoutPolicy | None = None,
        webhook_secret: str | None = None,
    ) -> Workflow:
        """Build and validate a new workflow.

        Args:
            workflow_id: Workflow identifier.
            name: Human-readable name.
            nodes: Nodes to include; ids must be unique.
            edges: Edges between the given nodes.
            version: Positive integer; defaults to ``1``.
            description: Optional summary.
            default_retry_policy: Workflow-wide default retry policy.
            default_timeout_policy: Workflow-wide default timeout policy.
            webhook_secret: Optional shared secret enabling the public webhook
                trigger.

        Raises:
            WorkflowValidationError: If the graph violates any structural
                invariant, including duplicate ids, unknown references,
                self-loops, duplicate edges, or cycles.
        """
        node_list = tuple(nodes)
        duplicate_nodes = cls._duplicate_node_ids(node_list)
        if duplicate_nodes:
            issue = ValidationIssue(
                IssueSeverity.ERROR,
                IssueCode.DUPLICATE_NODE,
                f"duplicate node id: {duplicate_nodes[0]}",
                node_id=duplicate_nodes[0],
            )
            raise WorkflowValidationError((issue,))
        workflow = cls(
            id=workflow_id,
            name=name,
            version=version,
            nodes={node.id: node for node in node_list},
            edges=tuple(edges),
            description=description,
            default_retry_policy=default_retry_policy,
            default_timeout_policy=default_timeout_policy,
            webhook_secret=webhook_secret,
        )
        issues = workflow.validate()
        if issues:
            raise WorkflowValidationError(issues)
        return workflow

    @staticmethod
    def _duplicate_node_ids(nodes: tuple[Node, ...]) -> tuple[NodeId, ...]:
        """Return ids that appear more than once, in first-seen order."""
        seen: set[NodeId] = set()
        duplicates: list[NodeId] = []
        for node in nodes:
            if node.id in seen and node.id not in duplicates:
                duplicates.append(node.id)
            seen.add(node.id)
        return tuple(duplicates)

    def validate(self) -> tuple[ValidationIssue, ...]:
        """Return every structural issue found, or an empty tuple.

        Validation does not raise; callers that need a hard guarantee use
        :meth:`create`, which raises on any ``ERROR`` issue.
        """
        issues: list[ValidationIssue] = []
        issues.extend(self._validate_header())
        issues.extend(self._validate_nodes())
        endpoints = self._validate_edges(issues)
        issues.extend(self._validate_graph(endpoints))
        return tuple(issues)

    def _validate_header(self) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []
        if not self.name.strip():
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.EMPTY_WORKFLOW_NAME,
                    "workflow name must not be blank",
                )
            )
        if self.version < 1:
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.INVALID_VERSION,
                    f"version must be >= 1, got {self.version}",
                )
            )
        return issues

    def _validate_nodes(self) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []
        if not self.nodes:
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.EMPTY_WORKFLOW,
                    "workflow must contain at least one node",
                )
            )
        for node in self.nodes.values():
            if not node.node_type:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.INVALID_NODE_TYPE,
                        "node_type must not be blank",
                        node_id=node.id,
                    )
                )
            if not node.name.strip():
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.EMPTY_NODE_NAME,
                        "node name must not be blank",
                        node_id=node.id,
                    )
                )
        return issues

    def _validate_edges(self, issues: list[ValidationIssue]) -> list[tuple[NodeId, NodeId]]:
        """Validate edge structure and return valid ``(source, target)`` pairs."""
        endpoints: list[tuple[NodeId, NodeId]] = []
        pairs: set[tuple[NodeId, NodeId]] = set()
        seen_ids: set[EdgeId] = set()
        for edge in self.edges:
            if edge.source not in self.nodes:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.UNKNOWN_NODE,
                        f"edge references unknown source node {edge.source}",
                        edge_id=edge.id,
                    )
                )
            if edge.target not in self.nodes:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.UNKNOWN_NODE,
                        f"edge references unknown target node {edge.target}",
                        edge_id=edge.id,
                    )
                )
            if edge.source == edge.target:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.SELF_LOOP,
                        f"edge connects node {edge.source} to itself",
                        node_id=edge.source,
                        edge_id=edge.id,
                    )
                )
            pair = (edge.source, edge.target)
            if pair in pairs:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.DUPLICATE_EDGE,
                        f"duplicate edge from {edge.source} to {edge.target}",
                        edge_id=edge.id,
                    )
                )
            else:
                pairs.add(pair)
            if edge.id in seen_ids:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.DUPLICATE_EDGE_ID,
                        f"duplicate edge id: {edge.id}",
                        edge_id=edge.id,
                    )
                )
            else:
                seen_ids.add(edge.id)
            if (
                edge.source in self.nodes
                and edge.target in self.nodes
                and edge.source != edge.target
            ):
                endpoints.append(pair)
        return endpoints

    def _validate_graph(self, endpoints: list[tuple[NodeId, NodeId]]) -> list[ValidationIssue]:
        if not self.nodes:
            return []
        issues: list[ValidationIssue] = []
        issues.extend(
            ValidationIssue(
                IssueSeverity.ERROR,
                IssueCode.CYCLE,
                f"cycle detected: {' -> '.join(cycle)}",
                node_id=cycle[0],
            )
            for cycle in find_cycles(endpoints)
        )
        entry = entry_points(self.nodes.keys(), endpoints)
        if not entry:
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.NO_ENTRY_POINT,
                    "every node has at least one incoming edge; no entry point exists",
                )
            )
        else:
            reachable = reachable_from(entry, endpoints)
            issues.extend(
                ValidationIssue(
                    IssueSeverity.WARNING,
                    IssueCode.DETACHED_NODE,
                    "node is not reachable from any entry point",
                    node_id=node_id,
                )
                for node_id in self.nodes
                if node_id not in reachable
            )
        return issues

    def next_version(self) -> Workflow:
        """Return a copy of this workflow with the version incremented by one."""
        return self.with_version(self.version + 1)

    def with_version(self, version: int) -> Workflow:
        """Return a copy of this workflow with the given version."""
        return Workflow(
            id=self.id,
            name=self.name,
            version=version,
            nodes=self.nodes,
            edges=self.edges,
            description=self.description,
            default_retry_policy=self.default_retry_policy,
            default_timeout_policy=self.default_timeout_policy,
            webhook_secret=self.webhook_secret,
        )
