"""Health check endpoints for the FlowOS API."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

from fastapi import APIRouter, Request, Response

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

router = APIRouter(prefix="/health", tags=["health"])
logger = logging.getLogger(__name__)

READINESS_PROBE_TIMEOUT_SECONDS = 5.0


@router.get("/live")
async def liveness() -> dict[str, str]:
    """Report that the process is alive and responding to requests.

    A liveness probe must only verify the process is running. It must never
    depend on external services, otherwise a healthy process would be
    restarted when a dependency is temporarily unavailable.
    """
    return {"status": "ok"}


@router.get("/ready")
async def readiness(request: Request, response: Response) -> dict[str, object]:
    """Report whether the service is ready to serve traffic.

    Runs every probe registered on ``app.state.readiness_checks`` (a sequence
    of zero-argument async callables that raise on failure); absent the
    attribute, no probes run and the service reports ready. Each probe is
    named by its ``__name__`` and bounded to
    :data:`READINESS_PROBE_TIMEOUT_SECONDS` so an unresponsive dependency
    cannot hang the route or hold a pool connection open indefinitely.

    The response body never repeats a probe's exception text: that can leak
    hostnames, credentials, or driver internals to an unauthenticated
    caller. Instead it reports a fixed ``"unavailable"`` (or ``"timeout"``)
    and the real exception is logged server-side.
    """
    probes: tuple[Callable[[], Awaitable[None]], ...] = tuple(
        getattr(request.app.state, "readiness_checks", ())
    )
    results: dict[str, str] = {}
    healthy = True
    for probe in probes:
        name = getattr(probe, "__name__", repr(probe))
        try:
            await asyncio.wait_for(probe(), timeout=READINESS_PROBE_TIMEOUT_SECONDS)
        except TimeoutError:
            healthy = False
            results[name] = "timeout"
            logger.warning(
                "readiness check %r timed out after %ss", name, READINESS_PROBE_TIMEOUT_SECONDS
            )
        except Exception:  # report every probe failure, not just expected exception types
            healthy = False
            results[name] = "unavailable"
            logger.warning("readiness check %r failed", name, exc_info=True)
        else:
            results[name] = "ok"
    if not healthy:
        response.status_code = 503
        return {"status": "not_ready", "checks": results}
    return {"status": "ready", "checks": results}
