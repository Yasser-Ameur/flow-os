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

import math
from dataclasses import dataclass, field
from enum import StrEnum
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
    from flowforge.domain.policies import NodeEffect, RetryPolicy, TimeoutPolicy

type ConfigValue = str | int | float | bool | list["ConfigValue"] | dict[str, "ConfigValue"] | None
"""Leaf and nested JSON-like values allowed inside a node configuration."""

type NodeConfig = Mapping[str, ConfigValue]
"""Configuration payload of a node, equivalent to a JSON object."""

MAX_LOOP_ITERATIONS = 1000
"""Hard authoring bound preventing a loop from expanding without limit."""


class JoinPolicy(StrEnum):
    """How a node decides that enough active incoming routes have arrived."""

    ALL = "all"
    ANY = "any"
    QUORUM = "quorum"


class InputAggregation(StrEnum):
    """How multiple edges targeting the same named input are combined."""

    LIST = "list"


class LoopExhaustion(StrEnum):
    """What it means when a loop reaches its bound without converging.

    A bounded loop stops for one of two opposite reasons. Its feedback
    condition can go false, which means the loop reached the state it was
    iterating toward. Or it can run out of iterations while the condition is
    still true, which means it was cut off part-way and its last value is not
    the answer — merely the furthest it got.

    Downstream nodes cannot tell those apart from the value alone, so the
    author declares which one is acceptable.
    """

    CONTINUE = "continue"
    """Carry on with the last value. The historical default."""

    FAIL = "fail"
    """Fail the execution, because a cut-off loop did not produce an answer."""


@dataclass(frozen=True, slots=True)
class LoopPolicy:
    """A statically bounded feedback edge.

    ``max_iterations`` counts the initial execution of the loop body. A value
    of ``1`` therefore records an explicit loop that never traverses its
    feedback edge, while ``3`` permits at most two feedback traversals.

    ``on_exhaustion`` declares whether reaching that bound with the condition
    still true is acceptable. It defaults to :attr:`LoopExhaustion.CONTINUE`
    so existing workflows keep their behaviour, but a loop that is iterating
    *toward* something — a retry-until-ready poll, a convergence step, a
    paginating fetch — should usually declare :attr:`LoopExhaustion.FAIL`.
    """

    max_iterations: int
    on_exhaustion: LoopExhaustion = LoopExhaustion.CONTINUE

    def __post_init__(self) -> None:
        if not 1 <= self.max_iterations <= MAX_LOOP_ITERATIONS:
            raise ValueError(
                f"max_iterations must be within [1, {MAX_LOOP_ITERATIONS}], "
                f"got {self.max_iterations}"
            )
        if not isinstance(self.on_exhaustion, LoopExhaustion):
            allowed = ", ".join(member.value for member in LoopExhaustion)
            raise ValueError(
                f"on_exhaustion must be one of [{allowed}], got {self.on_exhaustion!r}"
            )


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
        effect: Per-node override of the node type's declared effect, which
            governs whether a lost outcome may be retried. Node types describe
            themselves conservatively because they cannot know how they will be
            used — ``core.http.request`` cannot tell a ``GET`` from a ``POST``
            at registration time. An author who knows a specific use is a read
            declares it here rather than being stuck with the safe default.
            ``None`` means "use the node type's own declaration".
    """

    id: NodeId
    node_type: str
    name: str
    config: NodeConfig = field(default_factory=dict)
    retry_policy: RetryPolicy | None = None
    timeout_policy: TimeoutPolicy | None = None
    effect: NodeEffect | None = None
    join_policy: JoinPolicy = JoinPolicy.ALL
    join_threshold: int | None = None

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
    input_key: str | None = None
    aggregation: InputAggregation | None = None
    loop: LoopPolicy | None = None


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
        error_workflow_id: Optional workflow started automatically when a run
            of this workflow fails. Referential validity (the target exists,
            and is not this workflow) is enforced at the API layer, not here:
            the aggregate only carries the id.
        max_duration_seconds: Optional wall-clock budget for one run attempt.
            Node timeouts bound a single node; they do not bound a graph. A
            loop declaring ``max_iterations=1000`` over nodes with the default
            60-second timeout is inside every per-node budget and can still run
            for most of a day, so a bound on iteration *count* is not a bound
            on *time*. The deadline is checked between batches and between loop
            iterations, so a run can overshoot by at most the node that was
            already in flight.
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
    error_workflow_id: WorkflowId | None = None
    max_duration_seconds: float | None = None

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
        error_workflow_id: WorkflowId | None = None,
        max_duration_seconds: float | None = None,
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
            error_workflow_id: Optional workflow to start when a run of this
                workflow fails; existence and non-self-reference are checked
                by the API layer, not here.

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
            error_workflow_id=error_workflow_id,
            max_duration_seconds=max_duration_seconds,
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
        if self.max_duration_seconds is not None and (
            not math.isfinite(self.max_duration_seconds) or self.max_duration_seconds <= 0
        ):
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.INVALID_DURATION,
                    "max_duration_seconds must be a finite positive number, "
                    f"got {self.max_duration_seconds}",
                )
            )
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
            if node.join_policy is JoinPolicy.QUORUM:
                if node.join_threshold is None or node.join_threshold < 1:
                    issues.append(
                        ValidationIssue(
                            IssueSeverity.ERROR,
                            IssueCode.INVALID_JOIN,
                            "quorum join requires join_threshold >= 1",
                            node_id=node.id,
                        )
                    )
            elif node.join_threshold is not None:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.INVALID_JOIN,
                        "join_threshold is only valid with join_policy='quorum'",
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
                        IssueCode.SELF_LOOP if edge.loop is None else IssueCode.INVALID_LOOP,
                        f"edge connects node {edge.source} to itself; "
                        "bounded loops require distinct entry and exit nodes",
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
        incoming: dict[NodeId, list[Edge]] = {}
        incoming_pairs: set[tuple[NodeId, NodeId]] = set()
        for edge in self.edges:
            pair = (edge.source, edge.target)
            # A duplicate structural edge is already reported above. Do not
            # reinterpret the same defect as two deliveries to one input.
            if pair in incoming_pairs:
                continue
            incoming_pairs.add(pair)
            incoming.setdefault(edge.target, []).append(edge)
        for node_id, incoming_edges in incoming.items():
            node = self.nodes.get(node_id)
            if node is not None and node.join_policy is JoinPolicy.QUORUM:
                forward_count = sum(edge.loop is None for edge in incoming_edges)
                if node.join_threshold is not None and node.join_threshold > forward_count:
                    issues.append(
                        ValidationIssue(
                            IssueSeverity.ERROR,
                            IssueCode.INVALID_JOIN,
                            f"join_threshold {node.join_threshold} exceeds "
                            f"{forward_count} forward incoming edges",
                            node_id=node_id,
                        )
                    )
            by_key: dict[str, list[Edge]] = {}
            for edge in incoming_edges:
                key = edge.input_key or str(edge.source)
                by_key.setdefault(key, []).append(edge)
            for key, deliveries in by_key.items():
                if len(deliveries) > 1 and any(
                    edge.aggregation is not InputAggregation.LIST for edge in deliveries
                ):
                    issues.append(
                        ValidationIssue(
                            IssueSeverity.ERROR,
                            IssueCode.DUPLICATE_INPUT,
                            f"multiple edges deliver target input {key!r}; "
                            "set aggregation='list' on every delivery",
                            node_id=node_id,
                            edge_id=deliveries[-1].id,
                        )
                    )
        return endpoints

    def _validate_graph(self, endpoints: list[tuple[NodeId, NodeId]]) -> list[ValidationIssue]:
        if not self.nodes:
            return []
        issues: list[ValidationIssue] = []
        forward = [
            (edge.source, edge.target)
            for edge in self.edges
            if edge.loop is None
            and edge.source in self.nodes
            and edge.target in self.nodes
            and edge.source != edge.target
        ]
        issues.extend(
            ValidationIssue(
                IssueSeverity.ERROR,
                IssueCode.CYCLE,
                f"cycle detected: {' -> '.join(cycle)}",
                node_id=cycle[0],
            )
            for cycle in find_cycles(forward)
        )
        if not find_cycles(forward):
            for edge in self.edges:
                if (
                    edge.loop is None
                    or edge.source not in self.nodes
                    or edge.target not in self.nodes
                ):
                    continue
                if edge.source != edge.target and edge.source not in reachable_from(
                    {edge.target}, forward
                ):
                    issues.append(
                        ValidationIssue(
                            IssueSeverity.ERROR,
                            IssueCode.INVALID_LOOP,
                            f"loop edge {edge.id} does not close a forward path from "
                            f"{edge.target} to {edge.source}",
                            edge_id=edge.id,
                        )
                    )
        entry = entry_points(self.nodes.keys(), forward)
        if not entry:
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.NO_ENTRY_POINT,
                    "every node has at least one incoming edge; no entry point exists",
                )
            )
        else:
            reachable = reachable_from(entry, forward)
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
            error_workflow_id=self.error_workflow_id,
        )
