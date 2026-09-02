"""Tests for the shared poll loop every ``run_forever`` wraps."""

from __future__ import annotations

import asyncio
import logging

import pytest

from flowforge.application.polling import poll_forever


async def test_poll_forever_logs_a_failing_tick_and_keeps_looping(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("test.polling")
    calls = {"n": 0}
    reached_three = asyncio.Event()

    async def tick() -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        if calls["n"] >= 3:
            reached_three.set()

    with caplog.at_level(logging.ERROR, logger="test.polling"):
        task = asyncio.create_task(
            poll_forever(tick, interval=0.01, logger=logger, description="widget poll")
        )
        await asyncio.wait_for(reached_three.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert calls["n"] >= 3
    records = [r for r in caplog.records if r.name == "test.polling"]
    assert any("widget poll" in r.getMessage() for r in records)
    assert any(r.exc_info is not None for r in records)


async def test_poll_forever_propagates_cancellation() -> None:
    logger = logging.getLogger("test.polling")
    started = asyncio.Event()

    async def tick() -> None:
        started.set()
        await asyncio.sleep(10)

    task = asyncio.create_task(
        poll_forever(tick, interval=0.01, logger=logger, description="widget poll")
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
