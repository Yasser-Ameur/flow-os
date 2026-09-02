"""Tests for the health check endpoints."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from httpx import ASGITransport, AsyncClient

from flowforge.presentation.api import health as health_module
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    import pytest
    from httpx import AsyncClient as AsyncClientType


async def test_liveness_reports_process_alive(client: AsyncClientType) -> None:
    """The liveness probe returns a 200 with status ``ok``."""
    response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readiness_reports_ready_with_no_registered_checks(
    client: AsyncClientType,
) -> None:
    """With no ``readiness_checks`` on app state, the probe reports ready."""
    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {}}


async def test_readiness_runs_registered_checks_and_reports_ok() -> None:
    app = create_app()

    async def a_dependency() -> None:
        return None

    app.state.readiness_checks = (a_dependency,)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as test_client:
        response = await test_client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {"a_dependency": "ok"}}


async def test_readiness_reports_503_when_a_check_fails() -> None:
    app = create_app()

    async def healthy_dependency() -> None:
        return None

    async def broken_dependency() -> None:
        raise RuntimeError("connection refused")

    app.state.readiness_checks = (healthy_dependency, broken_dependency)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as test_client:
        response = await test_client.get("/health/ready")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["healthy_dependency"] == "ok"
    # The exception text (hostnames, driver internals) never reaches an
    # unauthenticated caller; only a fixed label does.
    assert body["checks"]["broken_dependency"] == "unavailable"
    assert "connection refused" not in response.text


async def test_readiness_reports_timeout_without_leaking_the_probe_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(health_module, "READINESS_PROBE_TIMEOUT_SECONDS", 0.01)
    app = create_app()

    async def slow_dependency() -> None:
        await asyncio.sleep(10)

    app.state.readiness_checks = (slow_dependency,)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as test_client:
        response = await test_client.get("/health/ready")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["slow_dependency"] == "timeout"
