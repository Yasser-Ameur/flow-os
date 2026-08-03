"""Compile a validated :class:`Workflow` into an executable plan.

The plan pre-computes everything the executor needs at run time: per-node
dependencies, effective retry/timeout policies, and the parallel batch layout
of the graph. Execution state stays in the executor; the plan is a pure,
immutable description of the topology plus node metadata.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING

from flowforge.domain.graph import parallel_batches

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.domain.ids import NodeId, WorkflowId
    from flowforge.domain.policies import RetryPolicy, TimeoutPolicy
    from flowforge.domain.workflow import NodeConfig, Workflow


@dataclass(frozen=True, slots=True)
class CompiledEdge:
    """A directed dependency between two compiled nodes.

    Attributes:
        source: Node producing the data.
        target: Node consuming it.
        condition: Optional expression evaluated with ``source``'s output; the
            edge is only taken when it evaluates truthy.
        data_key: Optional output key forwarded along the edge; when set only
            that key is routed to the target.
    """

    source: NodeId
    target: NodeId
    condition: str | None = None
    data_key: str | None = None


@dataclass(frozen=True, slots=True)
class CompiledNode:
    """A node ready for execution.

    ``retry_policy`` and ``timeout_policy`` are the effective policies already
    resolved against the workflow defaults, so the executor never has to merge
    them again.

    Attributes:
        node_id: Identifier of the node.
        node_type: Registered node type key.
        name: Human-readable label.
        config: Raw configuration; string values may contain ``{{ ... }}``
            expressions resolved against upstream outputs at run time.
        retry_policy: Effective retry policy, or ``None`` for no retries.
        timeout_policy: Effective timeout policy, or ``None`` for no bound.
        incoming: Edges entering this node.
        outgoing: Edges leaving this node.
    """

    node_id: NodeId
    node_type: str
    name: str
    config: NodeConfig
    retry_policy: RetryPolicy | None
    timeout_policy: TimeoutPolicy | None
    incoming: tuple[CompiledEdge, ...]
    outgoing: tuple[CompiledEdge, ...]


@dataclass(frozen=True, slots=True)
class CompiledExecutionPlan:
    """Immutable, ready-to-run description of a workflow.

    Attributes:
        workflow_id: Workflow being executed.
        workflow_name: Name of the workflow.
        version: Workflow version this plan was compiled from.
        nodes: Read-only mapping of node id to compiled node.
        batches: Layers of the graph that may execute concurrently; batch
            ``0`` holds the entry nodes.
        default_retry_policy: Workflow-wide retry default.
        default_timeout_policy: Workflow-wide timeout default.
    """

    workflow_id: WorkflowId
    workflow_name: str
    version: int
    nodes: Mapping[NodeId, CompiledNode]
    batches: tuple[tuple[NodeId, ...], ...]
    default_retry_policy: RetryPolicy | None = None
    default_timeout_policy: TimeoutPolicy | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))
        object.__setattr__(self, "batches", tuple(tuple(batch) for batch in self.batches))

    @property
    def entry_nodes(self) -> tuple[NodeId, ...]:
        """Return the nodes that can start immediately (batch ``0``)."""
        return self.batches[0] if self.batches else ()

    def outgoing_edges(self, node_id: NodeId) -> tuple[CompiledEdge, ...]:
        """Return the edges leaving ``node_id``."""
        return self.nodes[node_id].outgoing

    def incoming_edges(self, node_id: NodeId) -> tuple[CompiledEdge, ...]:
        """Return the edges entering ``node_id``."""
        return self.nodes[node_id].incoming


def compile_workflow(workflow: Workflow) -> CompiledExecutionPlan:
    """Compile ``workflow`` into a :class:`CompiledExecutionPlan`.

    The workflow must be valid (acyclic, with at least one entry node). Cyclic
    or otherwise un-compilable graphs raise ``ValueError``.

    Raises:
        ValueError: If the workflow graph contains a cycle.
    """
    outgoing_by_source: dict[NodeId, list[CompiledEdge]] = {}
    incoming_by_target: dict[NodeId, list[CompiledEdge]] = {}
    for edge in workflow.edges:
        compiled = CompiledEdge(
            source=edge.source,
            target=edge.target,
            condition=edge.condition,
            data_key=edge.data_key,
        )
        outgoing_by_source.setdefault(edge.source, []).append(compiled)
        incoming_by_target.setdefault(edge.target, []).append(compiled)

    nodes: dict[NodeId, CompiledNode] = {}
    for node_id, node in workflow.nodes.items():
        nodes[node_id] = CompiledNode(
            node_id=node_id,
            node_type=node.node_type,
            name=node.name,
            config=node.config,
            retry_policy=node.retry_policy or workflow.default_retry_policy,
            timeout_policy=node.timeout_policy or workflow.default_timeout_policy,
            incoming=tuple(incoming_by_target.get(node_id, ())),
            outgoing=tuple(outgoing_by_source.get(node_id, ())),
        )

    node_ids = list(workflow.nodes)
    endpoints = [(edge.source, edge.target) for edge in workflow.edges]
    batches: Sequence[Sequence[NodeId]] = parallel_batches(node_ids, endpoints)

    return CompiledExecutionPlan(
        workflow_id=workflow.id,
        workflow_name=workflow.name,
        version=workflow.version,
        nodes=nodes,
        batches=tuple(tuple(batch) for batch in batches),
        default_retry_policy=workflow.default_retry_policy,
        default_timeout_policy=workflow.default_timeout_policy,
    )
