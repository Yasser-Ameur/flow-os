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
