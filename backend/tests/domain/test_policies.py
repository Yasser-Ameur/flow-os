"""Tests for retry and timeout policies."""

from __future__ import annotations

import random

import pytest

from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy


def test_retry_defaults() -> None:
    policy = RetryPolicy()
    assert policy.max_attempts == 1
    assert policy.base_delay_seconds == 1.0
    assert policy.max_delay_seconds == 60.0
    assert policy.backoff is BackoffStrategy.EXPONENTIAL
    assert policy.jitter == 0.0
    assert policy.retries == 0


def test_retries_is_attempts_minus_one() -> None:
    assert RetryPolicy(max_attempts=4).retries == 3


@pytest.mark.parametrize("max_attempts", [0, -2])
def test_retry_rejects_invalid_max_attempts(max_attempts: int) -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        RetryPolicy(max_attempts=max_attempts)


@pytest.mark.parametrize("base_delay", [-1.0, float("nan"), float("inf")])
def test_retry_rejects_invalid_base_delay(base_delay: float) -> None:
    with pytest.raises(ValueError, match="base_delay_seconds"):
        RetryPolicy(base_delay_seconds=base_delay)


def test_retry_rejects_max_below_base() -> None:
    with pytest.raises(ValueError, match="max_delay_seconds"):
        RetryPolicy(base_delay_seconds=5.0, max_delay_seconds=4.0)


@pytest.mark.parametrize("jitter", [-0.1, 1.5, float("nan")])
def test_retry_rejects_invalid_jitter(jitter: float) -> None:
    with pytest.raises(ValueError, match="jitter"):
        RetryPolicy(jitter=jitter)


def test_delay_before_initial_attempt_is_zero() -> None:
    assert RetryPolicy().delay_for(0) == 0.0


def test_delay_rejects_negative_attempt() -> None:
    with pytest.raises(ValueError, match="attempt"):
        RetryPolicy().delay_for(-1)


def test_delay_fixed_is_constant() -> None:
    policy = RetryPolicy(backoff=BackoffStrategy.FIXED, base_delay_seconds=2.0)
    assert policy.delay_for(1) == 2.0
    assert policy.delay_for(5) == 2.0


def test_delay_linear_grows_with_attempt() -> None:
    policy = RetryPolicy(backoff=BackoffStrategy.LINEAR, base_delay_seconds=2.0)
    assert policy.delay_for(1) == 2.0
    assert policy.delay_for(3) == 6.0


def test_delay_exponential_doubles() -> None:
    policy = RetryPolicy(base_delay_seconds=1.0)
    assert policy.delay_for(1) == 1.0
    assert policy.delay_for(2) == 2.0
    assert policy.delay_for(3) == 4.0


def test_delay_is_capped_at_max() -> None:
    policy = RetryPolicy(
        backoff=BackoffStrategy.LINEAR, base_delay_seconds=10.0, max_delay_seconds=25.0
    )
    assert policy.delay_for(3) == 25.0


def test_delay_with_jitter_stays_within_bounds() -> None:
    policy = RetryPolicy(base_delay_seconds=10.0, max_delay_seconds=60.0, jitter=0.5)
    rng = random.Random(42)
    for attempt in range(1, 6):
        delay = policy.delay_for(attempt, randomness=rng)
        assert 5.0 <= delay <= 60.0


def test_delay_is_deterministic_without_rng() -> None:
    assert RetryPolicy(jitter=0.5).delay_for(2) == 2.0


def test_timeout_defaults() -> None:
    policy = TimeoutPolicy()
    assert policy.timeout_seconds == 60.0
    assert policy.hard_timeout_seconds is None


def test_timeout_accepts_explicit_values() -> None:
    policy = TimeoutPolicy(timeout_seconds=5.0, hard_timeout_seconds=30.0)
    assert policy.timeout_seconds == 5.0
    assert policy.hard_timeout_seconds == 30.0


@pytest.mark.parametrize("timeout", [0.0, -5.0, float("nan"), float("inf")])
def test_timeout_rejects_invalid_duration(timeout: float) -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        TimeoutPolicy(timeout_seconds=timeout)


def test_timeout_rejects_hard_below_timeout() -> None:
    with pytest.raises(ValueError, match="hard_timeout_seconds"):
        TimeoutPolicy(timeout_seconds=10.0, hard_timeout_seconds=5.0)


def test_timeout_rejects_non_finite_hard_timeout() -> None:
    with pytest.raises(ValueError, match="hard_timeout_seconds"):
        TimeoutPolicy(timeout_seconds=10.0, hard_timeout_seconds=float("inf"))


def test_retry_and_timeout_are_frozen() -> None:
    with pytest.raises(AttributeError):
        RetryPolicy().max_attempts = 2
    with pytest.raises(AttributeError):
        TimeoutPolicy().timeout_seconds = 2.0
