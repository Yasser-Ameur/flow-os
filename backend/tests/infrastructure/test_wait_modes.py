"""``core.wait``'s four resume modes: webhook, form, interval, at.

``interval`` and ``at`` are not a new mechanism -- they are the existing
``timeout_seconds``/``on_timeout`` deadline, with ``on_timeout`` forced to
``"continue"``. This covers the mode-dependent validation ``run()`` performs
(the manifest's ``config_schema`` cannot express cross-field requirements, the
same reason ``validate_form`` exists) -- see ``docs/engine.md``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

from flowforge.infrastructure.nodes.wait import WaitNode, validate_mode
from flowforge_sdk import NodeContext


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="w",
        node_name="wait",
        attempt=1,
        **kwargs,
    )


async def test_default_mode_is_webhook_and_suspends_like_before() -> None:
    result = await WaitNode().run(_context(config={}))
    assert result.suspended


async def test_unknown_mode_fails() -> None:
    result = await WaitNode().run(_context(config={"mode": "carrier-pigeon"}))
    assert not result.suspended
    assert result.error is not None
    assert "mode" in result.error


async def test_interval_mode_requires_timeout_seconds() -> None:
    result = await WaitNode().run(_context(config={"mode": "interval"}))
    assert not result.suspended
    assert result.error is not None
    assert "timeout_seconds" in result.error


async def test_interval_mode_rejects_a_non_positive_timeout() -> None:
    result = await WaitNode().run(_context(config={"mode": "interval", "timeout_seconds": 0}))
    assert not result.suspended
    assert result.error is not None


async def test_interval_mode_with_timeout_seconds_suspends() -> None:
    result = await WaitNode().run(_context(config={"mode": "interval", "timeout_seconds": 5}))
    assert result.suspended


async def test_at_mode_requires_resume_at() -> None:
    result = await WaitNode().run(_context(config={"mode": "at"}))
    assert not result.suspended
    assert result.error is not None
    assert "resume_at" in result.error


async def test_at_mode_rejects_a_naive_datetime() -> None:
    result = await WaitNode().run(
        _context(config={"mode": "at", "resume_at": "2099-01-01T00:00:00"})
    )
    assert not result.suspended
    assert result.error is not None
    assert "offset" in result.error


async def test_at_mode_rejects_a_past_instant() -> None:
    past = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    result = await WaitNode().run(_context(config={"mode": "at", "resume_at": past}))
    assert not result.suspended
    assert result.error is not None
    assert "future" in result.error


async def test_at_mode_with_a_future_instant_suspends() -> None:
    future = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    result = await WaitNode().run(_context(config={"mode": "at", "resume_at": future}))
    assert result.suspended


def test_validate_mode_accepts_webhook_and_form_with_no_extra_fields() -> None:
    assert validate_mode({}) is None
    assert validate_mode({"mode": "webhook"}) is None
    assert validate_mode({"mode": "form"}) is None
