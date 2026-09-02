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
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError

from flowforge.application.events import StoredEventRecords, safe_debug_value
from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import ExecutionEventHistoryRow, ExecutionRow

if TYPE_CHECKING:
    from collections.abc import Sequence
    from uuid import UUID

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: Statuses eligible for retention pruning; in-flight executions are never
#: deleted regardless of age or count.
_PRUNABLE_STATUSES = (
    ExecutionStatus.SUCCEEDED.value,
    ExecutionStatus.FAILED.value,
    ExecutionStatus.CANCELLED.value,
)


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
        # A row written before these columns existed reads back as the
        # documented default for each: "manual" trigger, no inputs.
        trigger=row.trigger if row.trigger is not None else "manual",
        inputs=row.inputs or {},
        resume_deadline=(
            ensure_utc(row.resume_deadline) if row.resume_deadline is not None else None
        ),
        resume_token=row.resume_token,
        cancel_requested_at=(
            ensure_utc(row.cancel_requested_at) if row.cancel_requested_at is not None else None
        ),
        parent_execution_id=(
            ExecutionId(row.parent_execution_id) if row.parent_execution_id is not None else None
        ),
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


def _inputs_json(state: ExecutionState) -> dict[str, object]:
    """Return the run's inputs, redacted and bounded like a node output.

    The same observability boundary applies here as to node outputs in event
    history (``event_to_record`` in ``application/events.py``): this column
    is read back through the executions API for humans to look at, so a
    credential accidentally passed in the run payload must not round-trip in
    the clear.
    """
    redacted = safe_debug_value(dict(state.inputs))
    return cast("dict[str, object]", redacted) if isinstance(redacted, dict) else {}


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
                    trigger=state.trigger,
                    inputs=_inputs_json(state) or None,
                    resume_deadline=state.resume_deadline,
                    resume_token=state.resume_token,
                    cancel_requested_at=state.cancel_requested_at,
                    parent_execution_id=state.parent_execution_id,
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
                # Unlike inputs, the trigger names *this* run of the
                # execution -- a resume overwrites it to "resume" even though
                # the row already exists, so it is last-write-wins like status.
                "trigger": state.trigger,
                # Last-write-wins, like status: set on the state that just
                # paused, absent (``None``) on every other state a save ever
                # writes, which is exactly how a wait's deadline and token
                # are meant to disappear the moment the run leaves PAUSED.
                "resume_deadline": state.resume_deadline,
                "resume_token": state.resume_token,
            }
            # ``cancel_requested_at`` is store-owned metadata set only by
            # ``request_cancel``: the domain layer's own computed states
            # (lifecycle snapshots, the executor's final result) never carry
            # it, so writing it unconditionally from ``state`` here would
            # clobber a cancel request that arrived between this caller's
            # read and now. Reaching a terminal status clears it either way.
            if state.status.value in _PRUNABLE_STATUSES:
                values["cancel_requested_at"] = None
            elif state.cancel_requested_at is not None:
                values["cancel_requested_at"] = state.cancel_requested_at
            if row.workflow_version is None:
                values["workflow_version"] = state.workflow_version
            if row.workflow_snapshot is None and snapshot:
                values["workflow_snapshot"] = snapshot
            inputs = _inputs_json(state)
            if row.inputs is None and inputs:
                # First-write-wins, like workflow_version/snapshot: the
                # inputs are the *original* run's payload, and a resume's own
                # payload (the waiting node's answer) must never overwrite it.
                values["inputs"] = inputs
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

    async def list(
        self,
        *,
        workflow_id: WorkflowId | None = None,
        parent_execution_id: ExecutionId | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow or parent."""
        query = select(ExecutionRow).order_by(
            ExecutionRow.started_at.desc(), ExecutionRow.execution_id.desc()
        )
        if workflow_id is not None:
            query = query.where(ExecutionRow.workflow_id == workflow_id)
        if parent_execution_id is not None:
            query = query.where(ExecutionRow.parent_execution_id == parent_execution_id)
        if offset:
            query = query.offset(offset)
        if limit is not None:
            query = query.limit(limit)
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_state(row) for row in rows)

    async def set_parent_execution_id(
        self, execution_id: ExecutionId, parent_execution_id: ExecutionId
    ) -> None:
        """Stamp ``parent_execution_id`` via a single predicated UPDATE.

        A single-column write rather than a read-modify-write of the whole
        row: by the time
        :class:`~flowforge.application.workflow_calls.SchedulerWorkflowInvoker`
        calls this, the child's own executor may already be running and
        saving progress, and a full-row write built from a snapshot read
        earlier would race those saves (stale ``schedule_sequence``, stale
        ``status``). Touching only this column is immune to that.
        """
        async with self._session_factory() as session:
            result = await session.execute(
                update(ExecutionRow)
                .where(ExecutionRow.execution_id == execution_id)
                .values(parent_execution_id=parent_execution_id)
                .execution_options(synchronize_session=False)
            )
            await session.commit()
            if cast("int", getattr(result, "rowcount", 0)) == 0:
                raise KeyError(f"execution {execution_id} not found")

    async def list_expired_waits(self, now: datetime) -> Sequence[ExecutionState]:
        """Return ``PAUSED`` rows whose ``resume_deadline`` is at or before ``now``."""
        query = select(ExecutionRow).where(
            ExecutionRow.status == ExecutionStatus.PAUSED.value,
            ExecutionRow.resume_deadline.is_not(None),
            ExecutionRow.resume_deadline <= now,
        )
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_state(row) for row in rows)

    async def transition(
        self, execution_id: ExecutionId, *, expected: ExecutionStatus, to: ExecutionStatus
    ) -> bool:
        """Compare-and-swap the stored status via a single predicated UPDATE.

        ``rowcount`` is the whole mechanism: the UPDATE either matches one row
        (this call performed the transition) or zero (the row is missing or
        its status was not ``expected``), and the database, not a prior
        SELECT, is what decides which. Two concurrent callers racing the same
        ``expected`` therefore cannot both succeed.

        This is also where ``resume_deadline`` and ``resume_token`` are
        cleared: every caller of this method (the resume route, the cancel
        route, the wait-deadline sweeper) is moving a row *off* ``PAUSED``,
        and a stale token or deadline must not survive that move -- a token
        already used to resume, or one for a run that was cancelled, must
        refuse the next presenter rather than accept it.
        """
        finished_at = datetime.now(UTC) if to is ExecutionStatus.CANCELLED else None
        values: dict[str, object] = {
            "status": to.value,
            "resume_deadline": None,
            "resume_token": None,
            "cancel_requested_at": None,
        }
        if finished_at is not None:
            values["finished_at"] = finished_at
        async with self._session_factory() as session:
            result = await session.execute(
                update(ExecutionRow)
                .where(
                    ExecutionRow.execution_id == execution_id,
                    ExecutionRow.status == expected.value,
                )
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            await session.commit()
            rowcount = cast("int", getattr(result, "rowcount", 0))
            return rowcount > 0

    async def request_cancel(self, execution_id: ExecutionId) -> bool:
        """Stamp ``cancel_requested_at`` via a single predicated UPDATE.

        See :meth:`~flowforge.application.ports.ExecutionRepository.request_cancel`.
        Only the status predicate gates this write -- the status column
        itself is untouched -- so ``rowcount`` alone answers whether the row
        was still ``PENDING``/``RUNNING`` when this ran.
        """
        async with self._session_factory() as session:
            result = await session.execute(
                update(ExecutionRow)
                .where(
                    ExecutionRow.execution_id == execution_id,
                    ExecutionRow.status.in_(
                        (ExecutionStatus.PENDING.value, ExecutionStatus.RUNNING.value)
                    ),
                )
                .values(cancel_requested_at=datetime.now(UTC))
                .execution_options(synchronize_session=False)
            )
            await session.commit()
            return cast("int", getattr(result, "rowcount", 0)) > 0

    async def prune(self, *, before: datetime | None, keep_latest: int | None) -> int:
        """Delete terminal executions past ``before`` or ``keep_latest``.

        Both passes only ever consider ``_PRUNABLE_STATUSES``; an in-flight
        execution's id never enters ``ids``. Deleting an execution's event
        history alongside its row, in the same transaction, is what keeps
        history from outliving the execution it replays.
        """
        async with self._session_factory() as session:
            ids: set[UUID] = set()
            if before is not None:
                aged = (
                    await session.execute(
                        select(ExecutionRow.execution_id).where(
                            ExecutionRow.status.in_(_PRUNABLE_STATUSES),
                            ExecutionRow.started_at < before,
                        )
                    )
                ).scalars()
                ids.update(aged)
            if keep_latest is not None:
                # The "keep the newest N" slice is done by the database via
                # OFFSET rather than by pulling every prunable id into memory
                # and slicing a Python list -- a deployment with hundreds of
                # thousands of terminal executions would otherwise load every
                # one of their ids just to prune a few.
                excess = (
                    await session.execute(
                        select(ExecutionRow.execution_id)
                        .where(ExecutionRow.status.in_(_PRUNABLE_STATUSES))
                        .order_by(ExecutionRow.started_at.desc(), ExecutionRow.execution_id.desc())
                        .offset(keep_latest)
                    )
                ).scalars()
                ids.update(excess)
            if not ids:
                return 0
            await session.execute(
                delete(ExecutionEventHistoryRow).where(
                    ExecutionEventHistoryRow.execution_id.in_(ids)
                )
            )
            await session.execute(delete(ExecutionRow).where(ExecutionRow.execution_id.in_(ids)))
            await session.commit()
            return len(ids)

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
