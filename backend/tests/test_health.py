"""Tests for the health check endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from httpx import AsyncClient


async def test_liveness_reports_process_alive(client: AsyncClient) -> None:
    """The liveness probe returns a 200 with status ``ok``."""
    response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readiness_reports_service_ready(client: AsyncClient) -> None:
    """The readiness probe returns a 200 with status ``ready``."""
    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}
