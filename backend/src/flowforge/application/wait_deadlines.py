"""Sweeps ``core.wait`` pauses whose deadline has passed.

A ``core.wait`` node may configure ``timeout_seconds``, stamped by the
scheduler onto :attr:`~flowforge.domain.execution.ExecutionState.resume_deadline`
at the moment a run pauses (see ``Scheduler._prepare_pause``). Nothing walks
paused executions on its own otherwise -- a pause is a row sitting in
storage until a caller resumes or cancels it -- so :class:`WaitDeadlineSweeper`
is the poll loop that notices an expired one and acts on the waiting node's
``on_timeout`` policy: ``"continue"`` submits a job that resumes the node
with an empty output, since running whatever comes after it genuinely needs
the executor; ``"fail"`` is applied directly on the executions row by
:meth:`~flowforge.application.scheduler.Scheduler.fail_expired_wait` --
``ErrorKind.TIMEOUT`` on the waiting node, no job, no queue -- so a short
deadline takes effect on time instead of queuing behind whatever this
process's worker is already doing. Mirrors
:class:`~flowforge.application.schedules.ScheduleDispatcher`'s poll-and-claim
shape either way.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from flowforge.application.polling import poll_forever
from flowforge.domain.execution import ExecutionStatus

if TYPE_CHECKING:
    from flowforge.application.ports import ExecutionRepository
    from flowforge.application.scheduler import Scheduler
    from flowforge.domain.execution import ExecutionState

logger = logging.getLogger(__name__)

_DEFAULT_ON_TIMEOUT = "fail"
_VALID_ON_TIMEOUT = frozenset({"fail", "continue"})


#: Modes that are, by definition, a deadline meant to resume the run rather
#: than fail it -- n8n's "time interval" and "specific time" Wait modes.
#: ``core.wait`` (infrastructure/nodes/wait.py) forces this at run time by
#: refusing to pause with a mismatched on_timeout, but the sweeper enforces
#: it again here from the persisted snapshot, independently of what that
#: snapshot's ``on_timeout`` field happens to say.
_AUTO_CONTINUE_MODES = frozenset({"interval", "at"})


def _on_timeout_policy(state: ExecutionState) -> str:
    """Return the waiting node's effective ``on_timeout`` policy, defaulting to ``"fail"``.

    Read from the execution's own ``workflow_snapshot`` -- the exact
    definition this run executed against, persisted on the executions row
    itself (not only on the checkpoint) -- rather than re-fetching the
    (possibly since-edited) live workflow definition. A wait in mode
    ``"interval"`` or ``"at"`` always resolves as ``"continue"``: those modes
    are themselves just a deadline meant to let the run proceed.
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
            if config.get("mode") in _AUTO_CONTINUE_MODES:
                return "continue"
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
        """Claim every expired wait and resolve each one per its ``on_timeout`` policy.

        Claiming is the same compare-and-swap the resume route itself uses
        (``PAUSED`` -> ``PENDING``): it is what lets N sweepers polling the
        same store act on one expired wait exactly once, since only one
        caller's CAS can match a given row. A sweeper that loses the race
        (another sweeper, or an ordinary resume/cancel, got there first)
        simply skips that execution.

        ``on_timeout: "fail"`` is applied directly on the row
        (:meth:`~flowforge.application.scheduler.Scheduler.fail_expired_wait`),
        with no job and no queue involved: a job queues behind whatever this
        process's worker is already doing, which can make a short
        ``timeout_seconds`` take as long as that worker's current attempt --
        observed directly, a ``timeout_seconds: 2`` wait behind a 30s
        ``core.delay`` child failed only after 30s. ``on_timeout: "continue"``
        still goes through a real job, because it genuinely needs the
        executor to run whatever comes after the waiting node, which
        ``fail_expired_wait`` deliberately cannot do.

        Returns:
            The number of expired waits actually resolved (failed directly,
            or handed to the scheduler as a continue job).
        """
        now = self._clock()
        expired = await self._executions.list_expired_waits(now)
        resolved = 0
        for state in expired:
            claimed = await self._executions.transition(
                state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
            )
            if not claimed:
                continue
            if _on_timeout_policy(state) == "fail":
                try:
                    await self._scheduler.fail_expired_wait(state.execution_id, state.workflow_id)
                except Exception:
                    logger.error(
                        "failed to apply wait timeout for execution %s",
                        state.execution_id,
                        exc_info=True,
                    )
                    continue
            else:
                try:
                    await self._scheduler.submit(
                        workflow_id=state.workflow_id,
                        payload={},
                        trigger="timeout",
                        resume_from=state.execution_id,
                    )
                except Exception:
                    logger.error(
                        "failed to submit timeout job for execution %s",
                        state.execution_id,
                        exc_info=True,
                    )
                    continue
            resolved += 1
        return resolved

    async def run_forever(self, *, poll_interval: float = 5.0) -> None:
        """Tick until cancelled.

        Unhandled failures from ``tick`` are logged and the loop keeps
        polling; see :func:`~flowforge.application.polling.poll_forever`.
        """
        await poll_forever(
            self.tick,
            interval=poll_interval,
            logger=logger,
            description="wait deadline sweeper tick",
        )
