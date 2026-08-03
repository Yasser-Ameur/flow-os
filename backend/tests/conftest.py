"""Shared pytest fixtures for the FlowForge backend test suite."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """Provide an API client bound to a fresh application instance.

    The client drives the ASGI application in-process via ``ASGITransport``,
    avoiding the need for a live HTTP server and the deprecated
    ``starlette.testclient`` stack.
    """
    transport = ASGITransport(app=create_app())
    async with AsyncClient(transport=transport, base_url="http://test") as test_client:
        yield test_client
