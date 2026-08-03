"""Health check endpoints for the FlowForge API."""

from __future__ import annotations

from fastapi import APIRouter

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live")
async def liveness() -> dict[str, str]:
    """Report that the process is alive and responding to requests.

    A liveness probe must only verify the process is running. It must never
    depend on external services, otherwise a healthy process would be
    restarted when a dependency is temporarily unavailable.
    """
    return {"status": "ok"}


@router.get("/ready")
async def readiness() -> dict[str, str]:
    """Report whether the service is ready to serve traffic.

    Dependency health checks (database, queue) are wired into this probe as
    soon as persistence and queueing are introduced. For now the API has no
    mandatory external dependencies.
    """
    return {"status": "ready"}
