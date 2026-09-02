"""Sweeps ``core.wait`` pauses whose deadline has passed.

A ``core.wait`` node may configure ``timeout_seconds``, stamped by the
scheduler onto :attr:`~flowforge.domain.execution.ExecutionState.resume_deadline`
at the moment a run pauses (see ``Scheduler._prepare_pause``). Nothing walks
paused executions on its own otherwise -- a pause is a row sitting in
storage until a caller resumes or cancels it -- so :class:`WaitDeadlineSweeper`
is the poll loop that notices an expired one and acts on the waiting node's
``on_timeout`` policy (``"continue"``: the node succeeds with empty output;
``"fail"``: the run ends ``FAILED`` with :attr:`~flowforge.domain.execution.ErrorKind.TIMEOUT`
on that node), mirroring :class:`~flowforge.application.schedules.ScheduleDispatcher`'s
poll-and-claim shape.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from flowforge.application.scheduler import TIMEOUT_FAIL_REASON
from flowforge.domain.execution import ExecutionStatus

if TYPE_CHECKING:
    from flowforge.application.ports import ExecutionRepository
    from flowforge.application.scheduler import Scheduler
    from flowforge.domain.execution import ExecutionState

logger = logging.getLogger(__name__)

_DEFAULT_ON_TIMEOUT = "fail"
_VALID_ON_TIMEOUT = frozenset({"fail", "continue"})


def _on_timeout_policy(state: ExecutionState) -> str:
    """Return the waiting node's ``on_timeout`` config, defaulting to ``"fail"``.

    Read from the execution's own ``workflow_snapshot`` -- the exact
    definition this run executed against, persisted on the executions row
    itself (not only on the checkpoint) -- rather than re-fetching the
    (possibly since-edited) live workflow definition.
    """
    waiting_node_id = state.waiting_node_id
    if waiting_node_id is None:
        return _DEFAULT_ON_TIMEOUT
    nodes = state.workflow_snapshot.get("nodes")
    if not isinstance(nodes, (list, tuple)):
        return _DEFAULT_ON_TIMEOUT
    for node in nodes:
        if not isinstance(node, Mapping) or node.get("id") != str(waiting_node_id):
            continue
        config = node.get("config")
        if isinstance(config, Mapping):
            value = config.get("on_timeout")
            if isinstance(value, str) and value in _VALID_ON_TIMEOUT:
                return value
        break
    return _DEFAULT_ON_TIMEOUT


class WaitDeadlineSweeper:
    """Polls an :class:`ExecutionRepository` and resolves expired waits.

    Args:
        executions: Store of execution snapshots to poll for expired pauses.
        scheduler: Scheduler each claimed execution submits its timeout job
            through.
        clock: Returns the current time; overridable for tests.
    """

    def __init__(
        self,
        executions: ExecutionRepository,
        scheduler: Scheduler,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._executions = executions
        self._scheduler = scheduler
        self._clock = clock

    async def tick(self) -> int:
        """Claim every expired wait and submit one timeout job for each.

        Claiming is the same compare-and-swap the resume route itself uses
        (``PAUSED`` -> ``PENDING``): it is what lets N sweepers polling the
        same store act on one expired wait exactly once, since only one
        caller's CAS can match a given row. A sweeper that loses the race
        (another sweeper, or an ordinary resume/cancel, got there first)
        simply skips that execution.

        Returns:
            The number of timeout jobs actually submitted.
        """
        now = self._clock()
        expired = await self._executions.list_expired_waits(now)
        submitted = 0
        for state in expired:
            claimed = await self._executions.transition(
                state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
            )
            if not claimed:
                continue
            reason = TIMEOUT_FAIL_REASON if _on_timeout_policy(state) == "fail" else None
            try:
                await self._scheduler.submit(
                    workflow_id=state.workflow_id,
                    payload={},
                    trigger="timeout",
                    resume_from=state.execution_id,
                    reason=reason,
                )
            except Exception:
                logger.error(
                    "failed to submit timeout job for execution %s",
                    state.execution_id,
                    exc_info=True,
                )
                continue
            submitted += 1
        return submitted

    async def run_forever(self, *, poll_interval: float = 5.0) -> None:
        """Tick until cancelled.

        Unhandled failures from ``tick`` are logged and the loop keeps
        polling, mirroring :meth:`~flowforge.application.schedules.ScheduleDispatcher.run_forever`.
        """
        while True:
            try:
                await self.tick()
            except Exception:
                logger.error("wait deadline sweeper tick failed", exc_info=True)
            await asyncio.sleep(poll_interval)
