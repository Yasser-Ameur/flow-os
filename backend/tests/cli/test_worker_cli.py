"""Tests for the ``flowforge worker`` command."""

from __future__ import annotations

import asyncio
import signal
from typing import TYPE_CHECKING

from flowforge.cli import main
from flowforge.cli.worker import _run
from flowforge.config import Settings

if TYPE_CHECKING:
    import pytest


def test_worker_group_is_dispatched(monkeypatch: pytest.MonkeyPatch) -> None:
    """``flowforge worker`` reaches the worker module's ``main``."""
    called: list[list[str]] = []

    def fake_main(argv: list[str]) -> int:
        called.append(argv)
        return 0

    monkeypatch.setattr("flowforge.cli.worker.main", fake_main)

    assert main(["worker"]) == 0
    assert called == [[]]


async def test_run_enters_and_exits_the_lifespan_until_stopped(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``_run`` builds the app, runs its lifespan with no HTTP, and returns on stop."""
    stop = asyncio.Event()
    settings = Settings()

    task = asyncio.create_task(_run(settings, stop=stop))
    await asyncio.sleep(0.05)
    assert not task.done()
    stop.set()
    await asyncio.wait_for(task, timeout=5)

    output = capsys.readouterr().err
    assert "flowos worker started (queue=memory)" in output
    assert "flowos worker stopped (queue=memory)" in output


async def test_run_falls_back_to_signal_signal_when_add_signal_handler_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the running loop cannot register signal handlers itself (as the
    Windows proactor loop cannot), ``_run`` falls back to ``signal.signal``
    with a handler that sets the stop event from the loop thread.
    """
    loop = asyncio.get_running_loop()

    def raise_not_implemented(sig: int, callback: object) -> None:
        raise NotImplementedError

    monkeypatch.setattr(loop, "add_signal_handler", raise_not_implemented)

    registered: dict[int, object] = {}

    def fake_signal(sig: int, handler: object) -> object:
        registered[sig] = handler
        return None

    monkeypatch.setattr(signal, "signal", fake_signal)

    stop = asyncio.Event()
    settings = Settings()

    task = asyncio.create_task(_run(settings, stop=stop))
    await asyncio.sleep(0.05)

    assert signal.SIGINT in registered
    handler = registered[signal.SIGINT]
    handler(signal.SIGINT, None)
    await asyncio.wait_for(task, timeout=5)

    assert stop.is_set()
