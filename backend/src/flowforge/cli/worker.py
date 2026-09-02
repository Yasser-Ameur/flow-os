"""``flowforge worker`` — run the job worker without an HTTP surface.

Builds the same composition root as the API (:func:`create_app`) so the
worker sees the same repositories, queue, and plugin wiring, but drives only
its lifespan: no ASGI server, no routes. This is what a self-hoster scales
independently of the API with ``docker compose up -d --scale worker=3``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
from typing import TYPE_CHECKING

from flowforge.config import Settings
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

logger = logging.getLogger(__name__)

__all__ = ["main"]


def _make_signal_fallback(
    loop: asyncio.AbstractEventLoop, stop: asyncio.Event
) -> Callable[[int, object], None]:
    """Build a ``signal.signal`` handler that sets *stop* on the event loop.

    A ``signal.signal`` handler runs outside the event loop, so it must hop
    back onto it with ``call_soon_threadsafe`` rather than touching the
    ``asyncio.Event`` directly.
    """

    def _handler(signum: int, frame: object) -> None:
        loop.call_soon_threadsafe(stop.set)

    return _handler


async def _run(settings: Settings, *, stop: asyncio.Event | None = None) -> None:
    """Run the worker lifespan until *stop* is set (or a signal arrives).

    ``stop`` is exposed for tests to trigger shutdown deterministically;
    production callers leave it unset and rely on SIGINT/SIGTERM.
    """
    app = create_app(settings=settings, start_worker=True)
    queue_kind = "redis" if settings.use_production_infrastructure else "memory"
    stop = stop if stop is not None else asyncio.Event()
    loop = asyncio.get_running_loop()
    sig_names = ["SIGINT", "SIGTERM"]
    if hasattr(signal, "SIGBREAK"):  # Windows Ctrl+Break
        sig_names.append("SIGBREAK")
    for sig_name in sig_names:
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            # The running loop cannot register signal handlers itself (the
            # Windows proactor loop, notably). Fall back to the classic
            # signal.signal API and hop back onto the loop thread-safely,
            # since a signal handler runs outside the event loop.
            signal.signal(sig, _make_signal_fallback(loop, stop))
    async with app.router.lifespan_context(app):
        logger.info("flowos worker started (queue=%s)", queue_kind)
        await stop.wait()
    logger.info("flowos worker stopped (queue=%s)", queue_kind)


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``flowforge worker``."""
    parser = argparse.ArgumentParser(
        prog="flowforge worker",
        description="Run the FlowOS job worker without serving HTTP.",
    )
    parser.parse_args(argv)
    settings = Settings.from_env()
    with contextlib.suppress(KeyboardInterrupt):  # pragma: no cover - interactive Ctrl+C
        asyncio.run(_run(settings))
    return 0


if __name__ == "__main__":
    sys.exit(main())
