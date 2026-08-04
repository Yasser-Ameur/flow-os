"""Shared pytest fixtures for the FlowOS backend test suite."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """Provide an API client bound to a fresh application instance.

    The client drives the ASGI application in-process via ``ASGITransport``,
    avoiding the need for a live HTTP server and the deprecated
    ``starlette.testclient`` stack. The password hasher uses a low-cost
    Argon2id profile to keep the suite fast.
    """
    transport = ASGITransport(
        app=create_app(hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1))
    )
    async with AsyncClient(transport=transport, base_url="http://test") as test_client:
        yield test_client
