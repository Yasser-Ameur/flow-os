"""Shared pytest fixtures for the FlowForge API tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from fastapi import FastAPI


@pytest.fixture
async def api() -> AsyncIterator[tuple[FastAPI, AsyncClient]]:
    """Provide a fresh application and an in-process ASGI client.

    Yields ``(app, client)`` so tests can reach the configured services
    through ``app.state`` while driving requests through ``client``.
    """
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as test_client:
        yield app, test_client
