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

from flowforge.domain.graph import parallel_batches, reachable_from

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
    from flowforge.domain.policies import NodeEffect, RetryPolicy, TimeoutPolicy
    from flowforge.domain.workflow import (
        InputAggregation,
        JoinPolicy,
        LoopExhaustion,
        NodeConfig,
        Workflow,
    )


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

    edge_id: EdgeId
    source: NodeId
    target: NodeId
    condition: str | None = None
    data_key: str | None = None
    input_key: str | None = None
    aggregation: InputAggregation | None = None
    max_iterations: int | None = None
    on_exhaustion: LoopExhaustion | None = None

    @property
    def is_loop(self) -> bool:
        """Whether this is an explicit bounded feedback edge."""
        return self.max_iterations is not None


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
        effect: Author's override of the node type's declared effect, or
            ``None`` to use the registry's declaration.
        incoming: Edges entering this node.
        outgoing: Edges leaving this node.
    """

    node_id: NodeId
    node_type: str
    name: str
    config: NodeConfig
    retry_policy: RetryPolicy | None
    timeout_policy: TimeoutPolicy | None
    effect: NodeEffect | None
    join_policy: JoinPolicy
    join_threshold: int | None
    incoming: tuple[CompiledEdge, ...]
    outgoing: tuple[CompiledEdge, ...]


@dataclass(frozen=True, slots=True)
class CompiledLoop:
    """A single-entry/single-exit bounded loop region."""

    edge: CompiledEdge
    body: frozenset[NodeId]
    batches: tuple[tuple[NodeId, ...], ...]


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
        max_duration_seconds: Wall-clock budget for one run attempt.
    """

    workflow_id: WorkflowId
    workflow_name: str
    version: int
    nodes: Mapping[NodeId, CompiledNode]
    batches: tuple[tuple[NodeId, ...], ...]
    loops: tuple[CompiledLoop, ...] = ()
    default_retry_policy: RetryPolicy | None = None
    default_timeout_policy: TimeoutPolicy | None = None
    max_duration_seconds: float | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))
        object.__setattr__(self, "batches", tuple(tuple(batch) for batch in self.batches))
        object.__setattr__(self, "loops", tuple(self.loops))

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
            edge_id=edge.id,
            source=edge.source,
            target=edge.target,
            condition=edge.condition,
            data_key=edge.data_key,
            input_key=edge.input_key,
            aggregation=edge.aggregation,
            max_iterations=edge.loop.max_iterations if edge.loop is not None else None,
            on_exhaustion=edge.loop.on_exhaustion if edge.loop is not None else None,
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
            effect=node.effect,
            join_policy=node.join_policy,
            join_threshold=node.join_threshold,
            incoming=tuple(incoming_by_target.get(node_id, ())),
            outgoing=tuple(outgoing_by_source.get(node_id, ())),
        )

    node_ids = list(workflow.nodes)
    endpoints = [(edge.source, edge.target) for edge in workflow.edges if edge.loop is None]
    batches: Sequence[Sequence[NodeId]] = parallel_batches(node_ids, endpoints)
    loops = _compile_loops(workflow, outgoing_by_source, endpoints)

    return CompiledExecutionPlan(
        workflow_id=workflow.id,
        workflow_name=workflow.name,
        version=workflow.version,
        nodes=nodes,
        batches=tuple(tuple(batch) for batch in batches),
        loops=loops,
        default_retry_policy=workflow.default_retry_policy,
        default_timeout_policy=workflow.default_timeout_policy,
        max_duration_seconds=workflow.max_duration_seconds,
    )


def _compile_loops(
    workflow: Workflow,
    outgoing_by_source: Mapping[NodeId, list[CompiledEdge]],
    forward_edges: Sequence[tuple[NodeId, NodeId]],
) -> tuple[CompiledLoop, ...]:
    """Compile bounded feedback edges into isolated deterministic regions.

    V1 intentionally requires loop regions to be disjoint and single-entry /
    single-exit. Those constraints make checkpoint resume and final-output
    routing unambiguous while still supporting ordinary sequential and
    parallel loop bodies.
    """
    reverse = [(target, source) for source, target in forward_edges]
    compiled: list[CompiledLoop] = []
    occupied: set[NodeId] = set()
    for edge in workflow.edges:
        if edge.loop is None:
            continue
        descendants = reachable_from({edge.target}, forward_edges)
        ancestors = reachable_from({edge.source}, reverse)
        body = frozenset(descendants & ancestors)
        if edge.source not in body or edge.target not in body:
            raise ValueError(f"loop edge {edge.id} does not close a forward path")
        overlap = occupied & body
        if overlap:
            joined = ", ".join(sorted(map(str, overlap)))
            raise ValueError(f"loop edge {edge.id} overlaps another loop at: {joined}")
        for source, target in forward_edges:
            if source not in body and target in body and target != edge.target:
                raise ValueError(
                    f"loop edge {edge.id} has non-entry inbound edge {source}->{target}"
                )
            if source in body and target not in body and source != edge.source:
                raise ValueError(
                    f"loop edge {edge.id} has non-exit outbound edge {source}->{target}"
                )
        induced = [
            (source, target)
            for source, target in forward_edges
            if source in body and target in body
        ]
        body_order = [node_id for node_id in workflow.nodes if node_id in body]
        loop_edge = next(
            item for item in outgoing_by_source[edge.source] if item.edge_id == edge.id
        )
        compiled.append(
            CompiledLoop(
                edge=loop_edge,
                body=body,
                batches=tuple(tuple(batch) for batch in parallel_batches(body_order, induced)),
            )
        )
        occupied.update(body)
    return tuple(compiled)
