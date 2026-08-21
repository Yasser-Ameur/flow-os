"""SQLAlchemy-backed :class:`ExecutionRepository` adapter.

Persists the summary of every execution snapshot: identity, workflow, status,
timestamps, and the terminal error. Node-level checkpoint data is deliberately
*not* stored — history is observable, but resume-from-checkpoint is out of
scope for this phase. ``save`` is an upsert so the store always holds the
latest snapshot per execution.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from copy import deepcopy
from typing import TYPE_CHECKING, cast

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from flowforge.application.events import StoredEventRecords
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import ExecutionEventHistoryRow, ExecutionRow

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
        workflow_version=row.workflow_version,
        workflow_snapshot=row.workflow_snapshot or {},
        schedule_sequence=row.schedule_sequence,
        status=ExecutionStatus(row.status),
        started_at=ensure_utc(row.started_at),
        finished_at=ensure_utc(row.finished_at) if row.finished_at is not None else None,
        error=_deserialize_error(row.error),
    )


def _json_safe(value: object) -> object:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return str(value)


def _snapshot_json(state: ExecutionState) -> dict[str, object]:
    return {str(key): _json_safe(value) for key, value in state.workflow_snapshot.items()}


class SqlExecutionRepository:
    """A SQLAlchemy-backed store of execution snapshots.

    Implements :class:`ExecutionRepository`. ``save`` keeps the latest
    snapshot per execution; ``list`` returns snapshots newest-first,
    optionally filtered by workflow. Node-level checkpoints are not stored.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._event_history_lock = asyncio.Lock()

    async def save(self, state: ExecutionState) -> None:
        """Upsert ``state`` as the latest snapshot for its execution.

        Two writers reach this row -- this store and the checkpoint store --
        and duplicate delivery can put two of each on one execution. Which
        path a writer takes is a matter of microseconds, so both have to
        decide alike; see ``test_checkpoint_concurrency.py``.
        """
        if await self._insert(state):
            return
        await self._update(state)

    async def _insert(self, state: ExecutionState) -> bool:
        """Create the execution's row, or report that somebody else did.

        The read is a fast path; the unique constraint is the authority. A
        competing insert that lands first turns this into an update, where the
        snapshot is folded into the row that now exists.
        """
        async with self._session_factory() as session:
            if await session.get(ExecutionRow, state.execution_id) is not None:
                return False
            session.add(
                ExecutionRow(
                    execution_id=state.execution_id,
                    workflow_id=state.workflow_id,
                    workflow_version=state.workflow_version,
                    workflow_snapshot=_snapshot_json(state) or None,
                    schedule_sequence=state.schedule_sequence,
                    status=state.status.value,
                    started_at=state.started_at,
                    finished_at=state.finished_at,
                    error=_serialize_error(state.error),
                )
            )
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                return False
        return True

    async def _update(self, state: ExecutionState) -> None:
        """Fold ``state`` into the row that already exists."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, state.execution_id)
            if row is None:
                raise KeyError(f"execution {state.execution_id} not found")
            if row.workflow_id != state.workflow_id:
                raise ValueError(f"execution {state.execution_id} workflow identity is immutable")
            if (
                row.workflow_version is not None
                and state.workflow_version is not None
                and row.workflow_version != state.workflow_version
            ):
                raise ValueError(f"execution {state.execution_id} workflow version is immutable")
            snapshot = _snapshot_json(state)
            if row.workflow_snapshot is not None and snapshot and row.workflow_snapshot != snapshot:
                raise ValueError(f"execution {state.execution_id} workflow snapshot is immutable")
            if state.schedule_sequence < row.schedule_sequence:
                raise ValueError(
                    f"execution {state.execution_id} schedule_sequence cannot move backwards"
                )
            values: dict[str, object] = {
                "status": state.status.value,
                "started_at": state.started_at,
                "finished_at": state.finished_at,
                "error": _serialize_error(state.error),
            }
            if row.workflow_version is None:
                values["workflow_version"] = state.workflow_version
            if row.workflow_snapshot is None and snapshot:
                values["workflow_snapshot"] = snapshot
            # The status is last-write-wins between duplicate runs, and
            # documented as such. The ordering mark is not this store's to
            # decide: the comparison above was made against a row that may
            # already have moved, and the checkpoint store reads the same
            # column. Raising it in its own predicated statement is what
            # keeps a stale writer's status from dragging the mark down
            # with it.
            await session.execute(
                update(ExecutionRow)
                .where(ExecutionRow.execution_id == state.execution_id)
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            await session.execute(
                update(ExecutionRow)
                .where(
                    ExecutionRow.execution_id == state.execution_id,
                    ExecutionRow.schedule_sequence < state.schedule_sequence,
                )
                .values(schedule_sequence=state.schedule_sequence)
                .execution_options(synchronize_session=False)
            )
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

    async def append_event_record(
        self,
        execution_id: ExecutionId,
        record: Mapping[str, object],
        *,
        limit: int,
    ) -> None:
        """Append a JSON-safe event record and atomically prune old entries."""
        if limit <= 0:
            raise ValueError("event history limit must be positive")
        # Event publication may fan out concurrently across ready nodes. The
        # lock prevents read-modify-write loss within this API process; the
        # row remains the durable restart boundary.
        async with self._event_history_lock, self._session_factory() as session:
            row = await session.get(ExecutionEventHistoryRow, execution_id)
            if row is None:
                row = ExecutionEventHistoryRow(
                    execution_id=execution_id,
                    events=[],
                    dropped=0,
                )
                session.add(row)
            records = [*row.events, deepcopy(dict(record))]
            overflow = max(0, len(records) - limit)
            if overflow:
                records = records[overflow:]
                row.dropped += overflow
            row.events = records
            await session.commit()

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        """Load retained event records and cumulative truncation metadata."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionEventHistoryRow, execution_id)
        if row is None:
            return StoredEventRecords()
        return StoredEventRecords(
            records=tuple(deepcopy(record) for record in row.events),
            dropped=row.dropped,
        )
