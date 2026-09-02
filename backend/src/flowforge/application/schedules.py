"""Cron-triggered dispatch of workflow jobs.

:class:`ScheduleRepository` stores schedules and hands out due ones through
``claim_due``, a compare-and-swap that lets several replicas share the work
without a distributed lock. :class:`ScheduleDispatcher` polls a repository and
submits a job through the existing :class:`~flowforge.application.scheduler.Scheduler`
for every schedule it claims, so a cron fire is just another job with
``trigger="cron"``.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from flowforge.application.scheduler import Scheduler
    from flowforge.domain.ids import ScheduleId, WorkflowId
    from flowforge.domain.schedule import Schedule

import asyncio

logger = logging.getLogger(__name__)

#: Bound on the stored ``last_error`` message. A driver or client exception
#: string is arbitrary text an operator did not author, so it is truncated
#: rather than stored whole -- and it is built from the exception alone,
#: never from the schedule's payload, which is where a credential would live.
_MAX_ERROR_LENGTH = 500


def _error_message(exc: Exception) -> str:
    message = f"{type(exc).__name__}: {exc}"
    return message[:_MAX_ERROR_LENGTH]


class ScheduleRepository(Protocol):
    """Stores and resolves cron schedules."""

    async def save(self, schedule: Schedule) -> None:
        """Upsert ``schedule``."""
        ...

    async def get(self, schedule_id: ScheduleId) -> Schedule:
        """Return the schedule with the given id.

        Raises:
            KeyError: If the schedule is unknown.
        """
        ...

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[Schedule]:
        """Return every stored schedule, optionally filtered by workflow."""
        ...

    async def delete(self, schedule_id: ScheduleId) -> None:
        """Remove the schedule with the given id.

        Raises:
            KeyError: If the schedule is unknown.
        """
        ...

    async def claim_due(self, *, now: datetime) -> Sequence[Schedule]:
        """Claim every enabled schedule whose ``next_run_at`` is at or before ``now``.

        Claiming is a compare-and-swap on ``next_run_at``: each due schedule
        is advanced to its next occurrence after ``now`` only if the row still
        holds the value this call last read, so two replicas racing the same
        row produce exactly one winner. The returned schedules carry the
        ``next_run_at`` that was due (the fire time), not the newly computed
        one -- that value is what a caller advanced, and is what identifies
        which occurrence just fired.
        """
        ...


class ScheduleDispatcher:
    """Polls a :class:`ScheduleRepository` and submits due schedules as jobs.

    Missed-fire policy: a schedule that falls due is fired at most once per
    ``tick``, regardless of how many occurrences were missed while nothing
    polled it. ``claim_due`` advances a claimed schedule straight to its next
    occurrence *after* ``now``, so a dispatcher that was down for an hour
    fires the schedule once on the next tick, not once for every occurrence it
    slept through.

    Args:
        repository: Store of schedules to claim due work from.
        scheduler: Job scheduler each claimed schedule submits a job through.
        clock: Returns the current time; overridable for tests.
    """

    def __init__(
        self,
        repository: ScheduleRepository,
        scheduler: Scheduler,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._repository = repository
        self._scheduler = scheduler
        self._clock = clock

    async def tick(self) -> int:
        """Claim every due schedule and submit one job for each.

        ``claim_due`` has already advanced every returned schedule's
        ``next_run_at`` before this method sees it, so a schedule is claimed
        work regardless of what happens next: submitting its job is
        best-effort from here on. Each submission is wrapped in its own
        ``try``/``except`` so one schedule's ``submit`` failure (a
        misconfigured workflow, a queue outage) does not stop the remaining
        claimed schedules from getting their job this tick -- they were
        already claimed, and skipping them silently would leave them waiting
        for their *next* occurrence instead of this one.

        A submission failure is not only logged: it is written onto the
        schedule itself (``last_error``, ``last_failure_at``) through the
        repository, because the schedule's own ``next_run_at`` has already
        moved on by the time ``submit`` is attempted -- an operator watching
        only logs would see nothing wrong with the schedule the next time
        they looked at it. The next fire that submits successfully clears
        ``last_error`` (through another repository write) but leaves
        ``last_failure_at`` in place, since that is the schedule's history of
        ever having failed, not its current state.

        Returns:
            The number of jobs actually submitted.
        """
        due = await self._repository.claim_due(now=self._clock())
        submitted = 0
        for schedule in due:
            fired_at = schedule.next_run_at
            scheduled_for = (fired_at or self._clock()).isoformat()
            try:
                await self._scheduler.submit(
                    workflow_id=schedule.workflow_id,
                    payload=dict(schedule.payload)
                    | {"schedule_id": str(schedule.id), "scheduled_for": scheduled_for},
                    trigger="cron",
                )
            except Exception as exc:
                logger.error(
                    "failed to submit job for schedule %s (workflow %s)",
                    schedule.id,
                    schedule.workflow_id,
                    exc_info=True,
                )
                failed = replace(
                    schedule,
                    last_error=_error_message(exc),
                    last_failure_at=self._clock(),
                )
                await self._repository.save(failed)
                continue
            if schedule.last_error is not None:
                await self._repository.save(replace(schedule, last_error=None))
            submitted += 1
        return submitted

    async def run_forever(self, *, poll_interval: float = 5.0) -> None:
        """Tick until cancelled.

        Unhandled failures from ``tick`` are logged and the loop keeps
        polling, mirroring :meth:`~flowforge.application.scheduler.Scheduler.run_forever`
        so a transient error does not kill the dispatcher -- but, unlike
        silently suppressing it, does not discard the failure either.
        """
        while True:
            try:
                await self.tick()
            except Exception:
                logger.error("schedule dispatcher tick failed", exc_info=True)
            await asyncio.sleep(poll_interval)
