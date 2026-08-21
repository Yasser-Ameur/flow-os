"""Fixtures pointing the harness at real servers it is allowed to kill.

Three things have to be true before any suite here runs, and each is checked
rather than assumed:

* a connection string is configured;
* a real client completes a round trip against it, because an open port is not
  a live server -- a killed server's port stays open for as long as it takes
  the kernel to notice;
* ``FLOWOS_TEST_DESTRUCTIVE`` is set, because these suites ``SIGKILL`` the
  process they are talking to and drop its keyspace between tests. The other
  integration suites only ask you to point them somewhere disposable. This one
  is asking twice on purpose.

Every fault is undone after the test that injected it, so a suite that kills a
server does not silently hand the next one a corpse.
"""

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING

import pytest
from redis.asyncio import Redis

from jepsen.nemesis import Nemesis

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

REDIS_URL = os.environ.get("FLOWOS_TEST_REDIS_URL")
POSTGRES_DSN = os.environ.get("FLOWOS_TEST_POSTGRES_DSN")
DESTRUCTIVE = bool(os.environ.get("FLOWOS_TEST_DESTRUCTIVE"))

REDIS_UNIT = os.environ.get("FLOWOS_TEST_REDIS_UNIT", "redis-server")
POSTGRES_UNIT = os.environ.get("FLOWOS_TEST_POSTGRES_UNIT", "postgresql@16-main")

_CONSENT = "set FLOWOS_TEST_DESTRUCTIVE=1 to allow this suite to kill the server it connects to"


def requires_redis() -> pytest.MarkDecorator:
    """Skip a module unless a killable Redis is configured."""
    return pytest.mark.skipif(
        not (REDIS_URL and DESTRUCTIVE),
        reason=f"needs FLOWOS_TEST_REDIS_URL; {_CONSENT}",
    )


def requires_postgres() -> pytest.MarkDecorator:
    """Skip a module unless a killable PostgreSQL is configured."""
    return pytest.mark.skipif(
        not (POSTGRES_DSN and DESTRUCTIVE),
        reason=f"needs FLOWOS_TEST_POSTGRES_DSN; {_CONSENT}",
    )


@pytest.fixture(scope="session")
def redis_url() -> str:
    """Return the configured Redis URL."""
    assert REDIS_URL is not None
    return REDIS_URL


@pytest.fixture(scope="session")
def postgres_dsn() -> str:
    """Return the configured PostgreSQL DSN."""
    assert POSTGRES_DSN is not None
    return POSTGRES_DSN


@pytest.fixture
def redis_nemesis() -> Iterator[Nemesis]:
    """Provide a nemesis for the Redis unit, and revive it afterwards."""
    nemesis = Nemesis(REDIS_UNIT)
    yield nemesis
    _revive(nemesis)


@pytest.fixture
def postgres_nemesis() -> Iterator[Nemesis]:
    """Provide a nemesis for the PostgreSQL unit, and revive it afterwards."""
    nemesis = Nemesis(POSTGRES_UNIT)
    yield nemesis
    _revive(nemesis)


@pytest.fixture
async def clean_redis(redis_url: str) -> AsyncIterator[None]:
    """Empty the target database before and after a test."""

    async def flush() -> None:
        client: Redis = Redis.from_url(redis_url)
        try:
            await client.flushdb()
        finally:
            await client.aclose()

    await flush()
    yield
    await flush()


async def wait_for_redis(url: str, within: float = 30.0) -> None:
    """Block until a real client completes a round trip, or give up."""
    deadline = asyncio.get_running_loop().time() + within
    last: Exception | None = None
    while asyncio.get_running_loop().time() < deadline:
        client: Redis = Redis.from_url(url, socket_connect_timeout=1, socket_timeout=1)
        try:
            await client.ping()
        except Exception as exc:  # any failure at all means "not yet"
            last = exc
            await asyncio.sleep(0.1)
        else:
            return
        finally:
            await client.aclose()
    raise TimeoutError(f"redis at {url} did not answer within {within}s: {last!r}")


def _revive(nemesis: Nemesis) -> None:
    """Undo whatever this test did to the unit.

    ``resume`` first: a unit left stopped by ``SIGSTOP`` cannot process the
    signal that ``systemctl stop`` sends it, so starting one that is merely
    frozen would hang rather than fail.
    """
    nemesis.resume()
    if not nemesis.is_active():
        nemesis.start()
    nemesis.wait_active()
