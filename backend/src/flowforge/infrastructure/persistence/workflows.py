"""SQLAlchemy-backed :class:`WorkflowRepository` adapter.

The workflow aggregate is stored in two places: its header fields live in
dedicated columns, and its graph (nodes, edges, and default policies) lives as
a JSON projection in the ``graph`` column. Round-tripping through JSON keeps
the schema stable as the graph model evolves and moves no domain logic into
the ORM layer.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import select, update

from flowforge.domain.errors import WorkflowVersionMismatchError
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import (
    Edge,
    InputAggregation,
    JoinPolicy,
    LoopExhaustion,
    LoopPolicy,
    Node,
    Workflow,
)
from flowforge.infrastructure.models import WorkflowRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.engine import CursorResult
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from flowforge.domain.workflow import NodeConfig


def _serialize_retry(policy: RetryPolicy | None) -> dict[str, object] | None:
    if policy is None:
        return None
    return {
        "max_attempts": policy.max_attempts,
        "base_delay_seconds": policy.base_delay_seconds,
        "max_delay_seconds": policy.max_delay_seconds,
        "backoff": policy.backoff.value,
        "jitter": policy.jitter,
    }


def _serialize_timeout(policy: TimeoutPolicy | None) -> dict[str, object] | None:
    if policy is None:
        return None
    return {
        "timeout_seconds": policy.timeout_seconds,
        "hard_timeout_seconds": policy.hard_timeout_seconds,
    }


def _serialize_workflow(workflow: Workflow) -> dict[str, object]:
    """Return the JSON-safe graph projection stored for ``workflow``."""
    return {
        "nodes": [
            {
                "id": node.id,
                "node_type": node.node_type,
                "name": node.name,
                "config": dict(node.config),
                "retry_policy": _serialize_retry(node.retry_policy),
                "timeout_policy": _serialize_timeout(node.timeout_policy),
                "join_policy": node.join_policy.value,
                "join_threshold": node.join_threshold,
            }
            for node in workflow.nodes.values()
        ],
        "edges": [
            {
                "id": edge.id,
                "source": edge.source,
                "target": edge.target,
                "condition": edge.condition,
                "data_key": edge.data_key,
                "input_key": edge.input_key,
                "aggregation": edge.aggregation.value if edge.aggregation is not None else None,
                "loop": (
                    {
                        "max_iterations": edge.loop.max_iterations,
                        "on_exhaustion": edge.loop.on_exhaustion.value,
                    }
                    if edge.loop is not None
                    else None
                ),
            }
            for edge in workflow.edges
        ],
        "default_retry_policy": _serialize_retry(workflow.default_retry_policy),
        "default_timeout_policy": _serialize_timeout(workflow.default_timeout_policy),
        "max_duration_seconds": workflow.max_duration_seconds,
    }


def _as_optional_float(value: object) -> float | None:
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def _as_config(value: object) -> NodeConfig:
    return cast("NodeConfig", value) if isinstance(value, dict) else {}


def _deserialize_retry(value: object) -> RetryPolicy | None:
    if value is None:
        return None
    data = cast("dict[str, object]", value)
    return RetryPolicy(
        max_attempts=cast("int", data["max_attempts"]),
        base_delay_seconds=cast("float", data["base_delay_seconds"]),
        max_delay_seconds=cast("float", data["max_delay_seconds"]),
        backoff=BackoffStrategy(cast("str", data["backoff"])),
        jitter=cast("float", data["jitter"]),
    )


def _deserialize_timeout(value: object) -> TimeoutPolicy | None:
    if value is None:
        return None
    data = cast("dict[str, object]", value)
    return TimeoutPolicy(
        timeout_seconds=cast("float", data["timeout_seconds"]),
        hard_timeout_seconds=cast("float | None", data.get("hard_timeout_seconds")),
    )


def _deserialize_node(value: object) -> Node:
    data = cast("dict[str, object]", value)
    return Node(
        id=NodeId(cast("str", data["id"])),
        node_type=cast("str", data["node_type"]),
        name=cast("str", data["name"]),
        config=_as_config(data.get("config")),
        retry_policy=_deserialize_retry(data.get("retry_policy")),
        timeout_policy=_deserialize_timeout(data.get("timeout_policy")),
        join_policy=JoinPolicy(cast("str", data.get("join_policy", "all"))),
        join_threshold=cast("int | None", data.get("join_threshold")),
    )


def _deserialize_edge(value: object) -> Edge:
    data = cast("dict[str, object]", value)
    loop = cast("dict[str, object] | None", data.get("loop"))
    return Edge(
        id=EdgeId(cast("str", data["id"])),
        source=NodeId(cast("str", data["source"])),
        target=NodeId(cast("str", data["target"])),
        condition=cast("str | None", data.get("condition")),
        data_key=cast("str | None", data.get("data_key")),
        input_key=cast("str | None", data.get("input_key")),
        aggregation=(
            InputAggregation(cast("str", data["aggregation"]))
            if data.get("aggregation") is not None
            else None
        ),
        loop=(
            LoopPolicy(
                max_iterations=cast("int", loop["max_iterations"]),
                # Rows written before the policy existed carry the old behaviour.
                on_exhaustion=LoopExhaustion(
                    cast("str", loop.get("on_exhaustion", LoopExhaustion.CONTINUE.value))
                ),
            )
            if loop is not None
            else None
        ),
    )


def _deserialize_workflow(row: WorkflowRow) -> Workflow:
    graph = row.graph
    nodes = [_deserialize_node(node) for node in cast("list[object]", graph["nodes"])]
    edges = [_deserialize_edge(edge) for edge in cast("list[object]", graph["edges"])]
    return Workflow.create(
        workflow_id=WorkflowId(row.id),
        name=row.name,
        version=row.version,
        nodes=nodes,
        edges=edges,
        description=row.description,
        default_retry_policy=_deserialize_retry(graph.get("default_retry_policy")),
        default_timeout_policy=_deserialize_timeout(graph.get("default_timeout_policy")),
        webhook_secret=row.webhook_secret,
        error_workflow_id=(
            WorkflowId(row.error_workflow_id) if row.error_workflow_id is not None else None
        ),
        # Rows written before the budget existed have no deadline.
        max_duration_seconds=_as_optional_float(graph.get("max_duration_seconds")),
    )


class SqlWorkflowRepository:
    """A SQLAlchemy-backed store of workflow definitions.

    Implements both :class:`WorkflowProvider` (read-only lookups used by the
    scheduler) and :class:`WorkflowRepository` (full CRUD). ``list`` returns
    workflows in insertion order; ``get`` and ``delete`` raise ``KeyError``
    for unknown ids.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save(self, workflow: Workflow, *, expected_version: int | None = None) -> None:
        """Upsert ``workflow``, optionally using an atomic version guard."""
        async with self._session_factory() as session:
            if expected_version is not None:
                result = cast(
                    "CursorResult[Any]",
                    await session.execute(
                        update(WorkflowRow)
                        .where(
                            WorkflowRow.id == workflow.id,
                            WorkflowRow.version == expected_version,
                        )
                        .values(
                            name=workflow.name,
                            version=workflow.version,
                            description=workflow.description,
                            webhook_secret=workflow.webhook_secret,
                            error_workflow_id=workflow.error_workflow_id,
                            graph=_serialize_workflow(workflow),
                        )
                    ),
                )
                if result.rowcount == 1:
                    await session.commit()
                    return
                actual = (
                    await session.execute(
                        select(WorkflowRow.version).where(WorkflowRow.id == workflow.id)
                    )
                ).scalar_one_or_none()
                if actual is None:
                    raise KeyError(f"workflow {workflow.id} not found")
                raise WorkflowVersionMismatchError(
                    expected_version=expected_version,
                    actual_version=actual,
                )
            existing = (
                await session.execute(select(WorkflowRow).where(WorkflowRow.id == workflow.id))
            ).scalar_one_or_none()
            if existing is None:
                session.add(
                    WorkflowRow(
                        id=workflow.id,
                        name=workflow.name,
                        version=workflow.version,
                        description=workflow.description,
                        webhook_secret=workflow.webhook_secret,
                        error_workflow_id=workflow.error_workflow_id,
                        graph=_serialize_workflow(workflow),
                        created_at=datetime.now(UTC),
                    )
                )
            else:
                existing.name = workflow.name
                existing.version = workflow.version
                existing.description = workflow.description
                existing.webhook_secret = workflow.webhook_secret
                existing.error_workflow_id = workflow.error_workflow_id
                existing.graph = _serialize_workflow(workflow)
            await session.commit()

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        """Return the workflow with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = (
                await session.execute(select(WorkflowRow).where(WorkflowRow.id == workflow_id))
            ).scalar_one_or_none()
        if row is None:
            raise KeyError(f"workflow {workflow_id} not found")
        return _deserialize_workflow(row)

    async def list(self, *, limit: int | None = None, offset: int = 0) -> Sequence[Workflow]:
        """Return stored workflows, in insertion order, optionally paged."""
        query = select(WorkflowRow).order_by(WorkflowRow.seq)
        if offset:
            query = query.offset(offset)
        if limit is not None:
            query = query.limit(limit)
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_workflow(row) for row in rows)

    async def delete(self, workflow_id: WorkflowId) -> None:
        """Remove the workflow with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = (
                await session.execute(select(WorkflowRow).where(WorkflowRow.id == workflow_id))
            ).scalar_one_or_none()
            if row is None:
                raise KeyError(f"workflow {workflow_id} not found")
            await session.delete(row)
            await session.commit()
