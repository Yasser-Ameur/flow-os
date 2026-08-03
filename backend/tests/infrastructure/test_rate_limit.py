"""Tests for the sliding-window rate limiter."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flowforge.infrastructure import rate_limit as rate_limit_module
from flowforge.infrastructure.rate_limit import SlidingWindowRateLimiter

if TYPE_CHECKING:
    import pytest


def test_allows_requests_up_to_limit() -> None:
    limiter = SlidingWindowRateLimiter()
    assert all(limiter.allow("caller", limit=3, window_seconds=60) for _ in range(3))


def test_denies_request_past_limit() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        assert limiter.allow("caller", limit=3, window_seconds=60)
    assert limiter.allow("caller", limit=3, window_seconds=60) is False


def test_keys_have_independent_budgets() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        limiter.allow("first", limit=3, window_seconds=60)
    assert limiter.allow("second", limit=3, window_seconds=60) is True


def test_denial_does_not_consume_budget() -> None:
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        limiter.allow("caller", limit=3, window_seconds=60)
    assert limiter.allow("caller", limit=3, window_seconds=60) is False
    assert limiter.allow("caller", limit=3, window_seconds=60) is False


def test_window_refills_after_elapsed_time(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module, "monotonic", lambda: now["value"])
    limiter = SlidingWindowRateLimiter()
    for _ in range(3):
        assert limiter.allow("caller", limit=3, window_seconds=60)

    now["value"] = 1_060.0
    assert limiter.allow("caller", limit=3, window_seconds=60) is True


def test_expired_hits_are_pruned_within_window(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": 1_000.0}
    monkeypatch.setattr(rate_limit_module, "monotonic", lambda: now["value"])
    limiter = SlidingWindowRateLimiter()
    assert limiter.allow("caller", limit=3, window_seconds=60)  # t=1000

    now["value"] = 1_059.0
    assert limiter.allow("caller", limit=3, window_seconds=60)  # t=1059
    assert limiter.allow("caller", limit=3, window_seconds=60)  # t=1059
    assert limiter.allow("caller", limit=3, window_seconds=60) is False

    now["value"] = 1_060.0
    assert limiter.allow("caller", limit=3, window_seconds=60) is True
