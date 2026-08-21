"""Retry and timeout policies for workflow execution.

Policies are immutable value objects: they describe *how* a node should be
retried and bounded in time. Deciding when to apply them belongs to the
execution engine in the ``application`` layer.

``delay_for`` is deterministic unless a :class:`random.Random` instance is
supplied, so callers can reproduce exact schedules in tests while production
code passes its own RNG when jitter is configured.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from random import Random


class BackoffStrategy(StrEnum):
    """How the delay between retries grows with each attempt."""

    FIXED = "fixed"
    LINEAR = "linear"
    EXPONENTIAL = "exponential"


class NodeEffect(StrEnum):
    """What a node does to the outside world, and therefore how it may be retried.

    This is the runtime's canonical notion. Two structurally identical mirrors
    exist because ``flowforge-sdk`` and ``flowforge-contracts`` are separately
    installable packages with zero dependencies — the same reason
    ``CredentialRequirementSpec``/``CredentialRequirement`` are mirrored.
    Infrastructure adapters convert to this enum at the boundary via
    :func:`node_effect_from_wire`; nothing in the application or domain layers
    handles the other two.

    This is the smallest classification that answers the only question the
    runtime actually needs to ask: *if the answer was lost, is running it again
    safe?* Four values, ordered from least to most dangerous.

    A definite failure — the node ran and said "failed" — is retried according
    to the retry policy for every effect, because the node itself asserted the
    outcome. This classification governs the *indeterminate* case only.
    """

    PURE = "pure"
    """No I/O at all; output depends only on input. Always safe to repeat."""

    READ_ONLY = "read_only"
    """Reads external state but changes nothing. Always safe to repeat."""

    IDEMPOTENT = "idempotent"
    """Changes external state, but a repeat with the same
    :attr:`~flowforge_sdk.NodeContext.idempotency_key` is absorbed by the
    external system rather than applied twice. Safe to repeat.

    Declaring this is a promise about the *external service*, not about the
    node's code. Declare it only when the service genuinely deduplicates.
    """

    UNSAFE = "unsafe"
    """Changes external state with no deduplication. **Not** safe to repeat.

    The conservative default. A node that does not declare its effect is
    treated as ``UNSAFE``, so an author who has not thought about retry safety
    cannot accidentally opt into duplicate side effects.
    """

    @property
    def retry_safe_when_indeterminate(self) -> bool:
        """Whether a lost outcome may be retried without risking duplication."""
        return self is not NodeEffect.UNSAFE


def node_effect_from_wire(value: object) -> NodeEffect:
    """Convert an SDK or contracts effect into the domain enum.

    Anything unrecognized becomes :attr:`NodeEffect.UNSAFE`. A host must never
    read "I do not understand this node" as "repeating it is safe", so the
    conversion fails closed rather than raising.
    """
    if isinstance(value, NodeEffect):
        return value
    raw = getattr(value, "value", value)
    if not isinstance(raw, str):
        return NodeEffect.UNSAFE
    try:
        return NodeEffect(raw)
    except ValueError:
        return NodeEffect.UNSAFE


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Configuration for retrying a failed node.

    Attributes:
        max_attempts: Total number of attempts including the initial run.
            Must be at least ``1``.
        base_delay_seconds: Base delay between attempts.
        max_delay_seconds: Upper bound for any single delay.
        backoff: Strategy that scales ``base_delay_seconds`` per attempt.
        jitter: Fraction (``0.0`` to ``1.0``) of the delay applied as random
            noise, used to avoid thundering-herd retries.
    """

    max_attempts: int = 1
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    backoff: BackoffStrategy = BackoffStrategy.EXPONENTIAL
    jitter: float = 0.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {self.max_attempts}")
        if not math.isfinite(self.base_delay_seconds) or self.base_delay_seconds < 0:
            raise ValueError(
                "base_delay_seconds must be a finite non-negative number, "
                f"got {self.base_delay_seconds}"
            )
        if (
            not math.isfinite(self.max_delay_seconds)
            or self.max_delay_seconds < self.base_delay_seconds
        ):
            raise ValueError(
                "max_delay_seconds must be finite and >= base_delay_seconds, "
                f"got max_delay_seconds={self.max_delay_seconds} "
                f"base_delay_seconds={self.base_delay_seconds}"
            )
        if not math.isfinite(self.jitter) or not 0.0 <= self.jitter <= 1.0:
            raise ValueError(f"jitter must be within [0.0, 1.0], got {self.jitter}")

    @property
    def retries(self) -> int:
        """Number of retries permitted after the initial attempt."""
        return self.max_attempts - 1

    def delay_for(self, attempt: int, randomness: Random | None = None) -> float:
        """Return the delay in seconds before the given retry.

        Args:
            attempt: One-based retry number; ``0`` is the initial run and
                always returns ``0.0``.
            randomness: Optional RNG used to apply jitter. When omitted the
                returned delay is deterministic.

        Returns:
            The delay to wait, bounded by ``max_delay_seconds``.
        """
        if attempt < 0:
            raise ValueError(f"attempt must be >= 0, got {attempt}")
        if attempt == 0:
            return 0.0
        if self.backoff is BackoffStrategy.FIXED:
            raw = self.base_delay_seconds
        elif self.backoff is BackoffStrategy.LINEAR:
            raw = self.base_delay_seconds * attempt
        else:
            raw = self.base_delay_seconds * (2 ** (attempt - 1))
        delay = min(raw, self.max_delay_seconds)
        if randomness is not None and self.jitter > 0.0:
            delay *= 1.0 + randomness.uniform(-self.jitter, self.jitter)
        return max(0.0, min(delay, self.max_delay_seconds))


@dataclass(frozen=True, slots=True)
class RestartPolicy:
    """How a supervisor responds when a plugin process dies.

    The shape of the problem: a plugin that crashes once should come back
    automatically, and a plugin that crashes every time it starts should stop
    being restarted so it does not burn a core spawning processes forever. The
    two are told apart by *how many crashes happened without a stable run in
    between*, not by a total count — a plugin that hiccups monthly is not a
    crash loop and should never exhaust its budget.

    Attributes:
        enabled: Whether crashes are recovered at all. Disabled means a crash
            is terminal, which is the right behaviour when an operator wants a
            supervisor above FlowOS to notice instead.
        max_consecutive_failures: Restarts allowed without an intervening
            stable run. Exceeding it marks the plugin ``FAILED`` for good.
        base_delay_seconds: Delay before the first restart.
        max_delay_seconds: Ceiling for the backoff delay.
        jitter: Fraction of the delay applied as random noise, so a fleet of
            workers restarting the same broken plugin does not synchronise
            into a thundering herd.
        stable_after_seconds: Uptime after which a restart counts as having
            worked, clearing the failure streak.
    """

    enabled: bool = True
    max_consecutive_failures: int = 5
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    jitter: float = 0.2
    stable_after_seconds: float = 60.0

    def __post_init__(self) -> None:
        if self.max_consecutive_failures < 0:
            raise ValueError(
                f"max_consecutive_failures must be >= 0, got {self.max_consecutive_failures}"
            )
        if not math.isfinite(self.base_delay_seconds) or self.base_delay_seconds < 0:
            raise ValueError(
                f"base_delay_seconds must be finite and non-negative, got {self.base_delay_seconds}"
            )
        if (
            not math.isfinite(self.max_delay_seconds)
            or self.max_delay_seconds < self.base_delay_seconds
        ):
            raise ValueError(
                "max_delay_seconds must be finite and >= base_delay_seconds, "
                f"got {self.max_delay_seconds}"
            )
        if not math.isfinite(self.jitter) or not 0.0 <= self.jitter <= 1.0:
            raise ValueError(f"jitter must be within [0.0, 1.0], got {self.jitter}")
        if not math.isfinite(self.stable_after_seconds) or self.stable_after_seconds < 0:
            raise ValueError(
                f"stable_after_seconds must be finite and non-negative, "
                f"got {self.stable_after_seconds}"
            )

    def should_restart(self, consecutive_failures: int) -> bool:
        """Whether a plugin with this failure streak gets another attempt."""
        return self.enabled and consecutive_failures <= self.max_consecutive_failures

    def delay_for(self, consecutive_failures: int, randomness: Random | None = None) -> float:
        """Return the backoff delay before the next restart.

        Exponential in the failure streak and clamped to
        :attr:`max_delay_seconds`, so a genuinely broken plugin settles into a
        slow retry rather than spinning.

        Args:
            consecutive_failures: One-based streak length; the first crash is
                ``1`` and waits :attr:`base_delay_seconds`.
            randomness: RNG used for jitter; omit for a deterministic delay.
        """
        if consecutive_failures < 1:
            return 0.0
        raw: float = self.base_delay_seconds * float(2 ** (consecutive_failures - 1))
        delay = min(raw, self.max_delay_seconds)
        if randomness is not None and self.jitter > 0.0:
            delay *= 1.0 + randomness.uniform(-self.jitter, self.jitter)
        return max(0.0, min(delay, self.max_delay_seconds))


@dataclass(frozen=True, slots=True)
class TimeoutPolicy:
    """Time bounds for a node execution.

    Attributes:
        timeout_seconds: Maximum duration for a single attempt.
        hard_timeout_seconds: Optional ceiling for the total time spent on a
            node across all attempts. When set it must be at least
            ``timeout_seconds``.
    """

    timeout_seconds: float = 60.0
    hard_timeout_seconds: float | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError(
                f"timeout_seconds must be a finite positive number, got {self.timeout_seconds}"
            )
        if self.hard_timeout_seconds is not None and (
            not math.isfinite(self.hard_timeout_seconds)
            or self.hard_timeout_seconds < self.timeout_seconds
        ):
            raise ValueError(
                "hard_timeout_seconds must be finite and >= timeout_seconds, "
                f"got hard_timeout_seconds={self.hard_timeout_seconds} "
                f"timeout_seconds={self.timeout_seconds}"
            )
