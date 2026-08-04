"""SQLAlchemy-backed :class:`ExecutionRepository` adapter.

Persists the summary of every execution snapshot: identity, workflow, status,
timestamps, and the terminal error. Node-level checkpoint data is deliberately
*not* stored — history is observable, but resume-from-checkpoint is out of
scope for this phase. ``save`` is an upsert so the store always holds the
latest snapshot per execution.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from sqlalchemy import select

from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import ExecutionRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _serialize_error(error: ExecutionError | None) -> dict[str, object] | None:
    if error is None:
        return None
    return {
        "kind": error.kind.value,
        "message": error.message,
        "node_id": error.node_id,
        "attempt": error.attempt,
    }


def _deserialize_error(value: dict[str, object] | None) -> ExecutionError | None:
    if value is None:
        return None
    return ExecutionError(
        kind=ErrorKind(cast("str", value["kind"])),
        message=cast("str", value["message"]),
        node_id=NodeId(cast("str", value["node_id"])) if value.get("node_id") is not None else None,
        attempt=cast("int | None", value.get("attempt")),
    )


def _deserialize_state(row: ExecutionRow) -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(row.execution_id),
        workflow_id=WorkflowId(row.workflow_id),
        status=ExecutionStatus(row.status),
        started_at=ensure_utc(row.started_at),
        finished_at=ensure_utc(row.finished_at) if row.finished_at is not None else None,
        error=_deserialize_error(row.error),
    )


class SqlExecutionRepository:
    """A SQLAlchemy-backed store of execution snapshots.

    Implements :class:`ExecutionRepository`. ``save`` keeps the latest
    snapshot per execution; ``list`` returns snapshots newest-first,
    optionally filtered by workflow. Node-level checkpoints are not stored.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save(self, state: ExecutionState) -> None:
        """Upsert ``state`` as the latest snapshot for its execution."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, state.execution_id)
            if row is None:
                session.add(
                    ExecutionRow(
                        execution_id=state.execution_id,
                        workflow_id=state.workflow_id,
                        status=state.status.value,
                        started_at=state.started_at,
                        finished_at=state.finished_at,
                        error=_serialize_error(state.error),
                    )
                )
            else:
                row.workflow_id = state.workflow_id
                row.status = state.status.value
                row.started_at = state.started_at
                row.finished_at = state.finished_at
                row.error = _serialize_error(state.error)
            await session.commit()

    async def get(self, execution_id: ExecutionId) -> ExecutionState:
        """Return the latest snapshot for ``execution_id``, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, execution_id)
        if row is None:
            raise KeyError(f"execution {execution_id} not found")
        return _deserialize_state(row)

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow."""
        query = select(ExecutionRow).order_by(
            ExecutionRow.started_at.desc(), ExecutionRow.execution_id.desc()
        )
        if workflow_id is not None:
            query = query.where(ExecutionRow.workflow_id == workflow_id)
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_state(row) for row in rows)
