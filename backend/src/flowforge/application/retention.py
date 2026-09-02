"""Bounded retention of execution history.

Left unpruned, the executions store grows without bound -- the same
operational gap n8n closes with ``EXECUTIONS_DATA_MAX_AGE`` and
``EXECUTIONS_DATA_PRUNE_MAX_COUNT``
(https://docs.n8n.io/hosting/scaling/execution-data/). :class:`ExecutionRetention`
periodically deletes old or excess *terminal* executions through
:meth:`~flowforge.application.ports.ExecutionRepository.prune`; in-flight runs
(``PENDING``, ``RUNNING``, ``PAUSED``) are never touched.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from flowforge.application.polling import poll_forever

if TYPE_CHECKING:
    from collections.abc import Callable

    from flowforge.application.ports import ExecutionRepository

logger = logging.getLogger(__name__)


class ExecutionRetention:
    """Periodically prunes old or excess terminal executions.

    Args:
        executions: Repository to prune through.
        max_age: Terminal executions older than this are deleted; ``None``
            disables age-based pruning.
        max_count: Terminal executions beyond this many (oldest first) are
            deleted after the age pass; ``None`` disables count-based pruning.
        clock: Returns the current time; overridable for tests.
    """

    def __init__(
        self,
        executions: ExecutionRepository,
        *,
        max_age: timedelta | None,
        max_count: int | None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._executions = executions
        self._max_age = max_age
        self._max_count = max_count
        self._clock = clock

    async def prune(self) -> int:
        """Delete terminal executions past the age or count bound, once.

        Returns:
            The number of executions deleted.
        """
        before = self._clock() - self._max_age if self._max_age is not None else None
        return await self._executions.prune(before=before, keep_latest=self._max_count)

    async def _tick(self) -> None:
        """One pruning pass, logging how much it deleted."""
        deleted = await self.prune()
        if deleted:
            logger.info("execution retention pruned %d execution(s)", deleted)

    async def run_forever(self, *, interval_seconds: float = 3600.0) -> None:
        """Prune on an interval until cancelled.

        Unhandled failures are logged and the loop keeps running; see
        :func:`~flowforge.application.polling.poll_forever`.
        """
        await poll_forever(
            self._tick,
            interval=interval_seconds,
            logger=logger,
            description="execution retention pass",
        )


__all__ = ["ExecutionRetention"]
