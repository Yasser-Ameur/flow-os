"""In-memory repository adapters for the application ports.

These adapters satisfy the :class:`WorkflowRepository` and
:class:`ExecutionRepository` protocols with dict-backed stores. They are
process-local and non-durable by design: they give tests and small
deployments a working persistence seam until a SQL-backed adapter replaces
them (same port, different implementation).
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from flowforge.application.events import StoredEventRecords
from flowforge.domain.errors import WorkflowVersionMismatchError
from flowforge.domain.execution import ExecutionStatus

#: Statuses with nothing left to cancel; a cancel flag never survives a save
#: that reaches one of them.
_TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from flowforge.application.ports import CredentialRepository
    from flowforge.domain.audit import AuditAction, AuditEvent
    from flowforge.domain.checkpoint import ExecutionCheckpoint
    from flowforge.domain.credentials import Credential
    from flowforge.domain.execution import ExecutionState
    from flowforge.domain.identity import User
    from flowforge.domain.ids import CredentialId, ExecutionId, ScheduleId, UserId, WorkflowId
    from flowforge.domain.schedule import Schedule
    from flowforge.domain.workflow import Workflow


class InMemoryWorkflowRepository:
    """A dict-backed store of workflow definitions.

    Implements both :class:`WorkflowProvider` (read-only lookups used by the
    scheduler) and :class:`WorkflowRepository` (full CRUD). ``list`` returns
    workflows in insertion order; ``get`` and ``delete`` raise ``KeyError``
    for unknown ids.
    """

    def __init__(self) -> None:
        self._workflows: dict[WorkflowId, Workflow] = {}

    async def save(self, workflow: Workflow, *, expected_version: int | None = None) -> None:
        """Upsert ``workflow``, optionally using an atomic version guard."""
        if expected_version is not None:
            try:
                current = self._workflows[workflow.id]
            except KeyError:
                raise KeyError(f"workflow {workflow.id} not found") from None
            if current.version != expected_version:
                raise WorkflowVersionMismatchError(
                    expected_version=expected_version,
                    actual_version=current.version,
                )
        self._workflows[workflow.id] = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        """Return the workflow with the given id, or raise ``KeyError``."""
        return self._workflows[workflow_id]

    async def list(self, *, limit: int | None = None, offset: int = 0) -> Sequence[Workflow]:
        """Return stored workflows, in insertion order, optionally paged."""
        workflows = tuple(self._workflows.values())
        if limit is None:
            return workflows
        return workflows[offset : offset + limit]

    async def delete(self, workflow_id: WorkflowId) -> None:
        """Remove the workflow with the given id, or raise ``KeyError``."""
        del self._workflows[workflow_id]


class InMemoryExecutionRepository:
    """A dict-backed store of execution snapshots.

    Implements :class:`ExecutionRepository`. ``save`` keeps the latest
    checkpoint per execution; ``list`` returns snapshots newest-first,
    optionally filtered by workflow.
    """

    def __init__(self) -> None:
        self._states: dict[ExecutionId, ExecutionState] = {}
        self._event_records: dict[ExecutionId, list[dict[str, object]]] = {}
        self._event_dropped: dict[ExecutionId, int] = {}

    async def save(self, state: ExecutionState) -> None:
        """Upsert ``state`` as the latest snapshot for its execution.

        ``cancel_requested_at`` is store-owned metadata: it is set only by
        :meth:`request_cancel`, and the domain layer's own computed states
        (the scheduler's lifecycle snapshots, the executor's final result)
        never carry it. A save that came with ``None`` therefore preserves
        whatever this store already has on file instead of clobbering a
        cancel request that arrived between when the caller read the row and
        now; reaching a terminal status clears it either way, since a
        finished execution has nothing left to cancel.
        """
        existing = self._states.get(state.execution_id)
        cancel_requested_at = state.cancel_requested_at
        if (
            cancel_requested_at is None
            and existing is not None
            and state.status not in _TERMINAL_EXECUTION_STATUSES
        ):
            cancel_requested_at = existing.cancel_requested_at
        if state.status in _TERMINAL_EXECUTION_STATUSES:
            cancel_requested_at = None
        if cancel_requested_at != state.cancel_requested_at:
            state = replace(state, cancel_requested_at=cancel_requested_at)
        if existing is not None:
            if existing.workflow_id != state.workflow_id:
                raise ValueError(f"execution {state.execution_id} workflow identity is immutable")
            if (
                existing.workflow_version is not None
                and state.workflow_version is not None
                and existing.workflow_version != state.workflow_version
            ):
                raise ValueError(f"execution {state.execution_id} workflow version is immutable")
            if (
                existing.workflow_snapshot
                and state.workflow_snapshot
                and existing.workflow_snapshot != state.workflow_snapshot
            ):
                raise ValueError(f"execution {state.execution_id} workflow snapshot is immutable")
            if state.schedule_sequence < existing.schedule_sequence:
                raise ValueError(
                    f"execution {state.execution_id} schedule_sequence cannot move backwards"
                )
            if state.workflow_version is None and existing.workflow_version is not None:
                state = replace(state, workflow_version=existing.workflow_version)
            if not state.workflow_snapshot and existing.workflow_snapshot:
                state = replace(state, workflow_snapshot=existing.workflow_snapshot)
            # Store-owned metadata like `cancel_requested_at` above:
            # `set_parent_execution_id` is the only writer of this field, and
            # an ordinary save from the executor or scheduler always carries
            # the domain default (`None`), so preserve whatever is on file
            # instead of erasing a parent link that landed between reads.
            if state.parent_execution_id is None and existing.parent_execution_id is not None:
                state = replace(state, parent_execution_id=existing.parent_execution_id)
        self._states[state.execution_id] = state

    async def get(self, execution_id: ExecutionId) -> ExecutionState:
        """Return the latest snapshot for ``execution_id``, or raise ``KeyError``."""
        return self._states[execution_id]

    async def list(
        self,
        *,
        workflow_id: WorkflowId | None = None,
        parent_execution_id: ExecutionId | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow or parent."""
        states: Iterable[ExecutionState] = self._states.values()
        if workflow_id is not None:
            states = (state for state in states if state.workflow_id == workflow_id)
        if parent_execution_id is not None:
            states = (state for state in states if state.parent_execution_id == parent_execution_id)
        ordered = tuple(sorted(states, key=lambda state: state.started_at, reverse=True))
        if limit is None:
            return ordered
        return ordered[offset : offset + limit]

    async def set_parent_execution_id(
        self, execution_id: ExecutionId, parent_execution_id: ExecutionId
    ) -> None:
        """Stamp ``parent_execution_id`` on an existing snapshot.

        A plain synchronous dict mutation with no ``await`` in between the
        read and the write, so nothing can interleave a concurrent ``save``
        between them the way it could on the SQL adapter -- see
        :meth:`~flowforge.application.ports.ExecutionRepository.set_parent_execution_id`.
        """
        existing = self._states.get(execution_id)
        if existing is None:
            raise KeyError(f"execution {execution_id} not found")
        self._states[execution_id] = replace(existing, parent_execution_id=parent_execution_id)

    async def transition(
        self, execution_id: ExecutionId, *, expected: ExecutionStatus, to: ExecutionStatus
    ) -> bool:
        """Compare-and-swap the stored status, mirroring the SQL adapter.

        This store has no concurrent writers of its own -- it is a plain
        dict -- but callers (the resume and cancel routes) share the same
        code path against both adapters, so the check-then-set here has to
        report the same outcome a real UPDATE ... WHERE would: exactly one
        caller sees ``True`` for a given ``expected`` value, and the way that
        holds under this adapter's own concurrent test suite is that no
        ``await`` happens between the read and the write.

        Also mirrors the SQL adapter in clearing ``resume_deadline`` and
        ``resume_token``: every caller of this method is moving the row off
        ``PAUSED``, and a stale token or deadline must not survive that move.
        """
        existing = self._states.get(execution_id)
        if existing is None or existing.status is not expected:
            return False
        finished_at = datetime.now(UTC) if to is ExecutionStatus.CANCELLED else existing.finished_at
        self._states[execution_id] = replace(
            existing,
            status=to,
            finished_at=finished_at,
            resume_deadline=None,
            resume_token=None,
            cancel_requested_at=None,
        )
        return True

    async def request_cancel(self, execution_id: ExecutionId) -> bool:
        """Stamp ``cancel_requested_at`` while the row is ``PENDING``/``RUNNING``.

        See :meth:`~flowforge.application.ports.ExecutionRepository.request_cancel`.
        """
        existing = self._states.get(execution_id)
        if existing is None or existing.status not in (
            ExecutionStatus.PENDING,
            ExecutionStatus.RUNNING,
        ):
            return False
        self._states[execution_id] = replace(existing, cancel_requested_at=datetime.now(UTC))
        return True

    async def list_expired_waits(self, now: datetime) -> Sequence[ExecutionState]:
        """Return ``PAUSED`` states whose ``resume_deadline`` is at or before ``now``."""
        return tuple(
            state
            for state in self._states.values()
            if state.status is ExecutionStatus.PAUSED
            and state.resume_deadline is not None
            and state.resume_deadline <= now
        )

    async def prune(self, *, before: datetime | None, keep_latest: int | None) -> int:
        """Delete terminal executions past ``before`` or ``keep_latest``."""
        prunable_statuses = frozenset(
            {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
        )
        ids: set[ExecutionId] = set()
        if before is not None:
            ids.update(
                execution_id
                for execution_id, state in self._states.items()
                if state.status in prunable_statuses and state.started_at < before
            )
        if keep_latest is not None:
            ordered = sorted(
                (
                    execution_id
                    for execution_id, state in self._states.items()
                    if state.status in prunable_statuses
                ),
                key=lambda execution_id: self._states[execution_id].started_at,
                reverse=True,
            )
            ids.update(ordered[keep_latest:])
        for execution_id in ids:
            del self._states[execution_id]
            self._event_records.pop(execution_id, None)
            self._event_dropped.pop(execution_id, None)
        return len(ids)

    async def append_event_record(
        self,
        execution_id: ExecutionId,
        record: Mapping[str, object],
        *,
        limit: int,
    ) -> None:
        """Append a safe event record and retain only the newest ``limit``."""
        if limit <= 0:
            raise ValueError("event history limit must be positive")
        records = self._event_records.setdefault(execution_id, [])
        records.append(deepcopy(dict(record)))
        overflow = max(0, len(records) - limit)
        if overflow:
            del records[:overflow]
            self._event_dropped[execution_id] = self._event_dropped.get(execution_id, 0) + overflow

    async def load_event_records(self, execution_id: ExecutionId) -> StoredEventRecords:
        """Return an isolated copy of bounded event records and drop metadata."""
        records = self._event_records.get(execution_id, ())
        return StoredEventRecords(
            records=tuple(deepcopy(record) for record in records),
            dropped=self._event_dropped.get(execution_id, 0),
        )


class InMemoryUserRepository:
    """A dict-backed store of accounts and their password hashes.

    Implements :class:`UserRepository`. ``save`` stores the encoded password
    hash alongside the user; ``credentials`` exposes the pair for the
    authentication service without leaking hashes through ``list``.
    """

    def __init__(self) -> None:
        self._users: dict[UserId, User] = {}
        self._passwords: dict[UserId, str] = {}
        self._email_index: dict[str, UserId] = {}

    async def save(self, user: User, *, password_hash: str) -> None:
        """Upsert ``user`` together with the encoded ``password_hash``."""
        self._users[user.id] = user
        self._passwords[user.id] = password_hash
        self._email_index[user.email] = user.id

    async def get(self, user_id: UserId) -> User:
        """Return the user with the given id, or raise ``KeyError``."""
        try:
            return self._users[user_id]
        except KeyError:
            raise KeyError(f"user {user_id} not found") from None

    async def get_by_email(self, email: str) -> User | None:
        """Return the user with the given (normalized) email, if any."""
        user_id = self._email_index.get(email.strip().lower())
        return None if user_id is None else self._users[user_id]

    async def credentials(self, email: str) -> tuple[User, str] | None:
        """Return ``(user, password_hash)`` for the email, if the account exists."""
        user = await self.get_by_email(email)
        if user is None:
            return None
        return user, self._passwords[user.id]

    async def list(self) -> Sequence[User]:
        """Return every stored user, in insertion order."""
        return tuple(self._users.values())


class InMemoryCredentialRepository:
    """A dict-backed store of workflow credentials.

    Implements :class:`CredentialRepository`. ``list`` returns credentials in
    insertion order; ``get`` and ``delete`` raise ``KeyError`` for unknown ids.
    Payloads are never logged here and the adapter exposes them only through
    the stored value object.
    """

    def __init__(self) -> None:
        self._credentials: dict[CredentialId, Credential] = {}

    async def save(self, credential: Credential) -> None:
        """Upsert ``credential``; later versions replace earlier ones."""
        self._credentials[credential.credential_id] = credential

    async def get(self, credential_id: CredentialId) -> Credential:
        """Return the credential with the given id, or raise ``KeyError``."""
        return self._credentials[credential_id]

    async def delete(self, credential_id: CredentialId) -> None:
        """Remove the credential with the given id, or raise ``KeyError``."""
        del self._credentials[credential_id]

    async def list(self) -> Sequence[Credential]:
        """Return every stored credential, in insertion order."""
        return tuple(self._credentials.values())

    async def compare_and_swap_payload(
        self,
        credential_id: CredentialId,
        *,
        expected_access_token: str,
        payload: Mapping[str, str],
        updated_at: datetime,
    ) -> bool:
        """Replace payload/updated_at only if the stored access_token is unchanged.

        No ``await`` happens between the check and the write, so this method
        runs as one atomic step from any other coroutine's point of view --
        asyncio only ever switches tasks at an ``await`` point.
        """
        current = self._credentials.get(credential_id)
        if current is None or current.payload.get("access_token") != expected_access_token:
            return False
        self._credentials[credential_id] = replace(current, payload=payload, updated_at=updated_at)
        return True


class StoredCredentialProvider:
    """Resolves stored credentials for nodes through ``CredentialRepository``.

    Implements :class:`CredentialProvider`. A credential is located by its
    ``name`` (the label assigned when it was stored) and, when the requirement
    names one, must match the expected ``credential_type``. Only the fields
    listed in the requirement's ``scopes`` are returned (empty scopes mean the
    full payload); the repository never exposes the payload to callers beyond
    what this provider hands to the node.
    """

    def __init__(self, repository: CredentialRepository) -> None:
        self._repository = repository

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        stored = await self._find_by_name(credential_name)
        if stored is None:
            raise KeyError(credential_name)
        if credential_type is not None and stored.credential_type.value != credential_type:
            raise KeyError(credential_name)
        payload = stored.payload
        if not scopes:
            return dict(payload)
        return {key: payload[key] for key in scopes if key in payload}

    async def _find_by_name(self, credential_name: str) -> Credential | None:
        for stored in await self._repository.list():
            if stored.name == credential_name:
                return stored
        return None


class InMemoryAuditLogRepository:
    """An append-only, process-local audit log.

    Implements :class:`AuditLogRepository`. Entries are never removed; ``list``
    returns the newest matching entries first, capped at ``limit``.
    """

    def __init__(self) -> None:
        self._events: list[AuditEvent] = []

    async def record(self, event: AuditEvent) -> None:
        """Append ``event`` to the log."""
        self._events.append(event)

    async def list(
        self,
        *,
        action: AuditAction | None = None,
        actor_id: UserId | None = None,
        resource_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[AuditEvent]:
        """Return matching entries, newest first, capped at ``limit``."""
        matching = self._events
        if action is not None:
            matching = [event for event in matching if event.action is action]
        if actor_id is not None:
            matching = [event for event in matching if event.actor_id == actor_id]
        if resource_type is not None:
            matching = [event for event in matching if event.resource_type == resource_type]
        return tuple(reversed(matching))[:limit]


class InMemoryCheckpointStore:
    """A dict-backed store of execution checkpoints.

    Implements :class:`CheckpointStore`. ``save`` keeps the latest checkpoint
    per execution; ``get`` raises ``KeyError`` for executions without one.

    The guards below belong to the port, not to a storage technology: an
    execution runs one workflow at one version, and ``schedule_sequence`` is a
    high-water mark that only moves forward. Leaving them to the SQL adapter
    alone would mean the suites that run on this store -- which is most of
    them -- exercise semantics no deployment has.
    """

    def __init__(self) -> None:
        self._checkpoints: dict[ExecutionId, ExecutionCheckpoint] = {}
        # The mark is kept beside the envelope rather than read out of it, for
        # the same reason the SQL store keeps it in its own column: a mark
        # written on its own has to be visible to the next read of it.
        self._marks: dict[ExecutionId, int] = {}

    async def save(self, checkpoint: ExecutionCheckpoint) -> None:
        """Upsert ``checkpoint`` under its execution id.

        Raises:
            ValueError: If the checkpoint rewrites the execution's workflow
                identity, version, or recorded definition, or moves its
                ordering mark backwards.
        """
        state = checkpoint.state
        existing = self._checkpoints.get(state.execution_id)
        if existing is not None:
            previous = existing.state
            if previous.workflow_id != state.workflow_id:
                raise ValueError(f"execution {state.execution_id} workflow identity is immutable")
            if (
                previous.workflow_version is not None
                and state.workflow_version is not None
                and previous.workflow_version != state.workflow_version
            ):
                raise ValueError(f"execution {state.execution_id} workflow version is immutable")
            if (
                previous.workflow_snapshot
                and state.workflow_snapshot
                and previous.workflow_snapshot != state.workflow_snapshot
            ):
                raise ValueError(f"execution {state.execution_id} workflow snapshot is immutable")
        if state.schedule_sequence < self._marks.get(state.execution_id, 0):
            raise ValueError(
                f"execution {state.execution_id} schedule_sequence cannot move backwards"
            )
        self._checkpoints[state.execution_id] = checkpoint
        self._marks[state.execution_id] = state.schedule_sequence

    async def mark_sequence(self, checkpoint: ExecutionCheckpoint) -> None:
        """Record the ordering mark, leaving the stored envelope alone.

        Raises:
            ValueError: If the checkpoint rewrites the execution's workflow
                identity or version, or moves its ordering mark backwards.
        """
        state = checkpoint.state
        existing = self._checkpoints.get(state.execution_id)
        if existing is None:
            await self.save(checkpoint)
            return
        previous = existing.state
        if previous.workflow_id != state.workflow_id:
            raise ValueError(f"execution {state.execution_id} workflow identity is immutable")
        if (
            previous.workflow_version is not None
            and state.workflow_version is not None
            and previous.workflow_version != state.workflow_version
        ):
            raise ValueError(f"execution {state.execution_id} workflow version is immutable")
        # The snapshot bound is deliberately not checked here. The SQL store
        # enforces it by reading the row first, and the whole point of a mark
        # is that it does not read the row; stating it here would make this
        # store refuse a write its counterpart accepts.
        if state.schedule_sequence < self._marks.get(state.execution_id, 0):
            raise ValueError(
                f"execution {state.execution_id} schedule_sequence cannot move backwards"
            )
        self._marks[state.execution_id] = state.schedule_sequence

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        """Return the checkpoint for ``execution_id``, or raise ``KeyError``."""
        return self._checkpoints[execution_id]

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        """Return the ordering mark recorded for ``execution_id``, or zero."""
        return self._marks.get(execution_id, 0)


class InMemoryScheduleRepository:
    """A dict-backed store of cron schedules.

    Implements :class:`ScheduleRepository`. ``get`` and ``delete`` raise
    ``KeyError`` for unknown ids. ``claim_due`` performs the same
    compare-and-swap on ``next_run_at`` the SQL adapter performs -- reading a
    schedule's current value and only advancing it if nothing else has
    already moved it -- so this store exercises the same claiming semantics a
    deployment relies on to keep two replicas from double-firing one row.
    """

    def __init__(self) -> None:
        self._schedules: dict[ScheduleId, Schedule] = {}

    async def save(self, schedule: Schedule) -> None:
        """Upsert ``schedule``."""
        self._schedules[schedule.id] = schedule

    async def get(self, schedule_id: ScheduleId) -> Schedule:
        """Return the schedule with the given id, or raise ``KeyError``."""
        return self._schedules[schedule_id]

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[Schedule]:
        """Return every stored schedule, optionally filtered by workflow."""
        schedules: Sequence[Schedule] = tuple(self._schedules.values())
        if workflow_id is not None:
            schedules = tuple(s for s in schedules if s.workflow_id == workflow_id)
        return schedules

    async def delete(self, schedule_id: ScheduleId) -> None:
        """Remove the schedule with the given id, or raise ``KeyError``."""
        del self._schedules[schedule_id]

    async def claim_due(self, *, now: datetime) -> Sequence[Schedule]:
        """Claim and advance every enabled schedule due at or before ``now``."""
        claimed: list[Schedule] = []
        for schedule_id, schedule in list(self._schedules.items()):
            if not schedule.enabled or schedule.next_run_at is None:
                continue
            if schedule.next_run_at > now:
                continue
            seen = schedule.next_run_at
            current = self._schedules.get(schedule_id)
            if current is None or current.next_run_at != seen:
                continue  # another caller already advanced this schedule
            new_next_run_at = schedule.next_fire(now)
            self._schedules[schedule_id] = replace(
                schedule,
                next_run_at=new_next_run_at,
                last_run_at=seen,
                updated_at=now,
            )
            claimed.append(replace(schedule, last_run_at=seen, updated_at=now))
        return tuple(claimed)
