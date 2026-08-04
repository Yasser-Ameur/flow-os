"""SQLAlchemy-backed :class:`WorkflowRepository` adapter.

The workflow aggregate is stored in two places: its header fields live in
dedicated columns, and its graph (nodes, edges, and default policies) lives as
a JSON projection in the ``graph`` column. Round-tripping through JSON keeps
the schema stable as the graph model evolves and moves no domain logic into
the ORM layer.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

from sqlalchemy import select

from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.models import WorkflowRow

if TYPE_CHECKING:
    from collections.abc import Sequence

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
            }
            for edge in workflow.edges
        ],
        "default_retry_policy": _serialize_retry(workflow.default_retry_policy),
        "default_timeout_policy": _serialize_timeout(workflow.default_timeout_policy),
    }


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
    )


def _deserialize_edge(value: object) -> Edge:
    data = cast("dict[str, object]", value)
    return Edge(
        id=EdgeId(cast("str", data["id"])),
        source=NodeId(cast("str", data["source"])),
        target=NodeId(cast("str", data["target"])),
        condition=cast("str | None", data.get("condition")),
        data_key=cast("str | None", data.get("data_key")),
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

    async def save(self, workflow: Workflow) -> None:
        """Upsert ``workflow``; later versions replace earlier ones."""
        async with self._session_factory() as session:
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
                        graph=_serialize_workflow(workflow),
                        created_at=datetime.now(UTC),
                    )
                )
            else:
                existing.name = workflow.name
                existing.version = workflow.version
                existing.description = workflow.description
                existing.webhook_secret = workflow.webhook_secret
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

    async def list(self) -> Sequence[Workflow]:
        """Return every stored workflow, in insertion order."""
        async with self._session_factory() as session:
            rows = (await session.execute(select(WorkflowRow).order_by(WorkflowRow.seq))).scalars()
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
