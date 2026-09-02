"""Shared poll loop for background workers.

Every ``run_forever`` in this package -- :class:`~flowforge.application.scheduler.Scheduler`,
:class:`~flowforge.application.schedules.ScheduleDispatcher`,
:class:`~flowforge.application.wait_deadlines.WaitDeadlineSweeper`, and
:class:`~flowforge.application.retention.ExecutionRetention` -- polls the same
shape: tick, log any failure, sleep, repeat, until cancelled. This is the one
place that shape lives, so each of the four ``run_forever`` methods is a thin
wrapper over :func:`poll_forever` rather than its own copy of the loop.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import logging
    from collections.abc import Awaitable, Callable


async def poll_forever(
    tick: Callable[[], Awaitable[object]],
    *,
    interval: float,
    logger: logging.Logger,
    description: str,
) -> None:
    """Call ``tick`` on ``interval``, forever, logging any failure it raises.

    An exception from ``tick`` is logged at ``error`` with ``description`` and
    a full traceback, then swallowed -- a transient failure must not kill the
    loop. Cancellation is not swallowed: ``asyncio.CancelledError`` (like
    every ``BaseException`` that is not an ``Exception``) is never caught
    here, so cancelling the task this coroutine runs in stops the loop the
    way cancelling any other coroutine does.

    Args:
        tick: Coroutine performing one poll pass; its return value is
            ignored.
        interval: Seconds to sleep between passes, including after a failed
            one.
        logger: Logger a failing ``tick`` is reported to.
        description: Short label identifying the loop in the logged message
            (for example ``"scheduler poll"``).
    """
    while True:
        try:
            await tick()
        except Exception:
            logger.error("%s failed", description, exc_info=True)
        await asyncio.sleep(interval)
