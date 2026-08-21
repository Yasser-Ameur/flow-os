"""Plugin lifecycle state machine.

Each loaded plugin has a :class:`PluginState` that tracks which capability it
implements, what lifecycle phase it is in, and when it last transitioned. The
state machine is governed by an explicit transition table — only the transitions
listed in ``_PLUGIN_TRANSITIONS`` are valid, and terminal states have no
outgoing edges.

The application layer owns orchestration (calling ``initialize``, starting the
transport, responding to heartbeats). The domain owns the rules: it validates
every transition and records the result as a new immutable snapshot.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from flowforge.domain.errors import InvalidTransitionError

if TYPE_CHECKING:
    from flowforge.domain.ids import CapabilityId, PluginId


class PluginStatus(StrEnum):
    """Lifecycle phase of a loaded plugin instance."""

    DISCOVERED = "discovered"
    """The plugin was found by the discovery mechanism but not yet contacted."""

    INITIALIZING = "initializing"
    """The host has sent an ``initialize`` handshake and is awaiting a response."""

    READY = "ready"
    """The handshake succeeded; the plugin is available for work."""

    RUNNING = "ready_and_running"
    """At least one execution is in flight on this plugin."""

    STOPPING = "stopping"
    """The host has sent ``shutdown`` and is waiting for the plugin to exit."""

    BACKOFF = "backoff"
    """The plugin died and is waiting out a delay before being restarted.

    Deliberately distinct from ``FAILED``. ``FAILED`` means the runtime has
    given up; ``BACKOFF`` means it has not. An operator watching a deployment
    needs to tell "this will heal itself in a moment" from "this needs me",
    and a supervisor needs a state in which the plugin is unbound but still
    owned. A ``DEGRADED`` state was considered and rejected: it would describe
    the same situation as ``BACKOFF`` plus a restart count, and
    :attr:`PluginState.restart_count` already carries that.
    """

    STOPPED = "stopped"
    """The plugin has exited cleanly."""

    FAILED = "failed"
    """The plugin encountered an unrecoverable error and can no longer serve requests."""


# Terminal states have no outgoing edges.
_PLUGIN_TRANSITIONS: dict[PluginStatus, frozenset[PluginStatus]] = {
    PluginStatus.DISCOVERED: frozenset(
        {PluginStatus.INITIALIZING, PluginStatus.STOPPED, PluginStatus.FAILED}
    ),
    PluginStatus.INITIALIZING: frozenset(
        {PluginStatus.READY, PluginStatus.BACKOFF, PluginStatus.FAILED}
    ),
    PluginStatus.READY: frozenset(
        {
            PluginStatus.RUNNING,
            PluginStatus.STOPPING,
            PluginStatus.BACKOFF,
            PluginStatus.FAILED,
        }
    ),
    PluginStatus.RUNNING: frozenset(
        {
            PluginStatus.READY,
            PluginStatus.STOPPING,
            PluginStatus.BACKOFF,
            PluginStatus.FAILED,
        }
    ),
    PluginStatus.STOPPING: frozenset({PluginStatus.STOPPED, PluginStatus.FAILED}),
    # A backed-off plugin either gets another go, is stopped by a host
    # shutdown, or exhausts its restart budget and is given up on.
    PluginStatus.BACKOFF: frozenset(
        {PluginStatus.INITIALIZING, PluginStatus.STOPPED, PluginStatus.FAILED}
    ),
}


def _require_plugin_transition(current: PluginStatus, target: PluginStatus) -> None:
    """Validate that *target* is reachable from *current*.

    Raises:
        InvalidTransitionError: If the transition is not in the table.
    """
    allowed = _PLUGIN_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidTransitionError(
            f"cannot transition plugin from {current.value} to {target.value}"
        )


@dataclass(frozen=True, slots=True)
class PluginState:
    """Immutable snapshot of a loaded plugin's lifecycle.

    Attributes:
        plugin_id: Unique identifier of this plugin instance.
        capability_id: Dotted identifier of the capability this plugin
            implements.
        status: Current lifecycle phase.
        display_name: Human-readable label (mirrors the manifest).
        error: Error message when the status is ``FAILED``.
        discovered_at: When the discovery mechanism found the plugin.
        initialized_at: When the ``initialize`` handshake was sent.
        ready_at: When the plugin first reached ``READY``.
        stopped_at: When the plugin reached ``STOPPED``.
        finished_at: When the plugin reached a terminal status (``STOPPED``
            or ``FAILED``).
        active_executions: Number of in-flight executions; zero unless the
            status is ``RUNNING`` or ``STOPPING``.
        restart_count: How many times the supervisor has restarted this plugin
            since discovery. Never reset, so an operator can see churn even
            after the plugin has settled.
        consecutive_failures: Crashes since the plugin last ran stably. Reset
            once a restart proves durable, which is what lets a plugin that
            merely hiccups recover its full restart budget instead of slowly
            using it up over days.
        last_crash_at: When the plugin most recently died unexpectedly.
        restart_at: When the supervisor intends to try again; set only in
            ``BACKOFF``.
    """

    plugin_id: PluginId
    capability_id: CapabilityId
    status: PluginStatus = PluginStatus.DISCOVERED
    display_name: str = ""
    error: str | None = None
    discovered_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    initialized_at: datetime | None = None
    ready_at: datetime | None = None
    stopped_at: datetime | None = None
    finished_at: datetime | None = None
    active_executions: int = 0
    restart_count: int = 0
    consecutive_failures: int = 0
    last_crash_at: datetime | None = None
    restart_at: datetime | None = None

    def __post_init__(self) -> None:
        if self.active_executions < 0:
            raise ValueError(f"active_executions must be >= 0, got {self.active_executions}")
        if self.restart_count < 0:
            raise ValueError(f"restart_count must be >= 0, got {self.restart_count}")
        if self.consecutive_failures < 0:
            raise ValueError(f"consecutive_failures must be >= 0, got {self.consecutive_failures}")
        if self.status is PluginStatus.FAILED and not self.error:
            raise ValueError("error must be set when status is FAILED")

    def transition(
        self, target: PluginStatus, *, error: str | None = None, at: datetime | None = None
    ) -> PluginState:
        """Return a copy of this state with the given target status.

        Args:
            target: The status to transition to.
            error: Error message; required when transitioning to ``FAILED``.
            at: Timestamp of the transition; defaults to the current UTC time.

        Raises:
            InvalidTransitionError: If *target* is not reachable.
            ValueError: If transitioning to ``FAILED`` without an error message.
        """
        _require_plugin_transition(self.status, target)
        now = at or datetime.now(UTC)
        finished_at = self.finished_at
        if target is PluginStatus.STOPPED or target is PluginStatus.FAILED:
            finished_at = now
        if target is PluginStatus.FAILED and not error:
            raise ValueError("error is required when transitioning to FAILED")
        return replace(
            self,
            status=target,
            error=error or self.error,
            initialized_at=(now if target is PluginStatus.INITIALIZING else self.initialized_at),
            ready_at=now if target is PluginStatus.READY else self.ready_at,
            stopped_at=now if target is PluginStatus.STOPPED else self.stopped_at,
            finished_at=finished_at,
            active_executions=(
                0
                if target
                in (
                    PluginStatus.STOPPING,
                    PluginStatus.STOPPED,
                    PluginStatus.FAILED,
                    PluginStatus.BACKOFF,
                )
                else self.active_executions
            ),
            # Leaving BACKOFF clears the intent; entering it is recorded by
            # ``enter_backoff`` which knows the delay.
            restart_at=None if target is not PluginStatus.BACKOFF else self.restart_at,
        )

    def record_crash(self, *, at: datetime | None = None) -> PluginState:
        """Record that the plugin died unexpectedly.

        Bookkeeping only — it does not move the status, because the supervisor
        decides whether the crash leads to ``BACKOFF`` or ``FAILED``.
        """
        now = at or datetime.now(UTC)
        return replace(
            self,
            consecutive_failures=self.consecutive_failures + 1,
            last_crash_at=now,
        )

    def enter_backoff(self, *, restart_at: datetime, error: str) -> PluginState:
        """Move to ``BACKOFF``, remembering when the retry is due."""
        state = self.transition(PluginStatus.BACKOFF)
        return replace(state, restart_at=restart_at, error=error)

    def record_restart(self) -> PluginState:
        """Count a restart attempt as it begins."""
        return replace(self, restart_count=self.restart_count + 1)

    def record_stable(self) -> PluginState:
        """Forget the crash streak after the plugin has run stably.

        A plugin that crashes once a week is not a crash loop, and should not
        eventually exhaust a budget meant to catch one.
        """
        return replace(self, consecutive_failures=0, error=None)

    def start_execution(self) -> PluginState:
        """Record that a new execution has been dispatched to this plugin.

        The plugin must be in ``READY`` or ``RUNNING`` status. The first call
        transitions ``READY`` → ``RUNNING``.

        Raises:
            InvalidTransitionError: If the plugin is not ready to accept work.
        """
        if self.status is PluginStatus.READY:
            state = self.transition(PluginStatus.RUNNING)
        elif self.status is PluginStatus.RUNNING:
            state = self
        else:
            raise InvalidTransitionError(
                f"cannot start execution on plugin in status {self.status.value}"
            )
        return replace(state, active_executions=state.active_executions + 1)

    def finish_execution(self) -> PluginState:
        """Record that an in-flight execution has completed.

        Decrements the active execution counter. If the counter reaches zero
        and the status is ``RUNNING``, the plugin returns to ``READY``.

        Raises:
            ValueError: If there are no active executions to finish.
        """
        if self.active_executions <= 0:
            raise ValueError("no active executions to finish")
        new_count = self.active_executions - 1
        if new_count == 0 and self.status is PluginStatus.RUNNING:
            return replace(self.transition(PluginStatus.READY), active_executions=0)
        return replace(self, active_executions=new_count)

    @property
    def is_terminal(self) -> bool:
        """Whether the plugin has reached a terminal status."""
        return self.status in (PluginStatus.STOPPED, PluginStatus.FAILED)

    @property
    def is_supervised(self) -> bool:
        """Whether the supervisor still owns this plugin's lifecycle.

        True while a restart is pending. Distinguishes "not usable right now"
        from "not coming back", which the ``/plugins`` API and operators both
        need.
        """
        return self.status is PluginStatus.BACKOFF

    @property
    def can_accept_work(self) -> bool:
        """Whether the plugin is available to run new executions."""
        return self.status in (PluginStatus.READY, PluginStatus.RUNNING)
