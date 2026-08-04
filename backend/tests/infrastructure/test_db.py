"""Tests for the SQLAlchemy infrastructure: engine, sessions, and models."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING
from uuid import uuid4

from sqlalchemy import inspect, select
from sqlalchemy.ext.asyncio import AsyncEngine

from flowforge.domain.credentials import CredentialType
from flowforge.domain.identity import Role
from flowforge.infrastructure.db import (
    create_engine,
    database_url,
    ensure_utc,
)
from flowforge.infrastructure.models import (
    AuditEventRow,
    CredentialRow,
    ExecutionRow,
    UserRow,
    WorkflowRow,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

EXPECTED_TABLES = frozenset({"audit_events", "credentials", "executions", "users", "workflows"})


async def test_metadata_defines_all_persistence_tables(db_engine: AsyncEngine) -> None:
    def table_names(sync_connection: Connection) -> set[str]:
        return set(inspect(sync_connection).get_table_names())

    async with db_engine.connect() as connection:
        found = await connection.run_sync(table_names)

    assert found >= EXPECTED_TABLES


async def test_workflow_row_round_trips(session_factory: async_sessionmaker[AsyncSession]) -> None:
    row = WorkflowRow(
        id=uuid4(),
        name="wf",
        version=1,
        description="desc",
        webhook_secret="secret",
        graph={"nodes": [{"id": "a"}], "edges": []},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    async with session_factory() as session:
        session.add(row)
        await session.commit()

    async with session_factory() as session:
        stored = (await session.execute(select(WorkflowRow))).scalar_one()
        assert stored.id == row.id
        assert stored.name == "wf"
        assert stored.version == 1
        assert stored.webhook_secret == "secret"
        assert stored.graph == {"nodes": [{"id": "a"}], "edges": []}


async def test_execution_row_round_trips(session_factory: async_sessionmaker[AsyncSession]) -> None:
    row = ExecutionRow(
        execution_id=uuid4(),
        workflow_id=uuid4(),
        status="running",
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        finished_at=None,
        error={"kind": "runtime", "message": "boom"},
    )
    async with session_factory() as session:
        session.add(row)
        await session.commit()

    async with session_factory() as session:
        stored = (await session.execute(select(ExecutionRow))).scalar_one()
        assert stored.status == "running"
        assert stored.error == {"kind": "runtime", "message": "boom"}
        assert stored.finished_at is None


async def test_user_row_round_trips(session_factory: async_sessionmaker[AsyncSession]) -> None:
    row = UserRow(
        id=uuid4(),
        email="admin@example.com",
        password_hash="hash",
        roles=[Role.ADMIN.value],
        is_active=True,
    )
    async with session_factory() as session:
        session.add(row)
        await session.commit()

    async with session_factory() as session:
        stored = (await session.execute(select(UserRow))).scalar_one()
        assert stored.email == "admin@example.com"
        assert stored.roles == [Role.ADMIN.value]
        assert stored.is_active is True


async def test_credential_row_round_trips(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = CredentialRow(
        credential_id=uuid4(),
        name="api",
        credential_type=CredentialType.API_KEY.value,
        payload={"token": "s3cret"},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        updated_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    async with session_factory() as session:
        session.add(row)
        await session.commit()

    async with session_factory() as session:
        stored = (await session.execute(select(CredentialRow))).scalar_one()
        assert stored.name == "api"
        assert stored.payload == {"token": "s3cret"}


async def test_audit_row_round_trips(session_factory: async_sessionmaker[AsyncSession]) -> None:
    row = AuditEventRow(
        audit_id=uuid4(),
        actor_id=None,
        action="auth.login",
        resource_type="user",
        resource_id=None,
        outcome="denied",
        detail={"reason": "bad password"},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    async with session_factory() as session:
        session.add(row)
        await session.commit()

    async with session_factory() as session:
        stored = (await session.execute(select(AuditEventRow))).scalar_one()
        assert stored.action == "auth.login"
        assert stored.outcome == "denied"
        assert stored.detail == {"reason": "bad password"}
        assert stored.actor_id is None


def test_database_url_falls_back_to_sqlite(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_DATABASE_URL", raising=False)
    monkeypatch.delenv("FLOWFORGE_DATABASE_URL", raising=False)

    assert database_url() == "sqlite+aiosqlite:///flowos.db"


def test_database_url_reads_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_DATABASE_URL", "postgresql+asyncpg://db")

    assert database_url() == "postgresql+asyncpg://db"


def test_database_url_falls_back_to_legacy_name(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_DATABASE_URL", raising=False)
    monkeypatch.setenv("FLOWFORGE_DATABASE_URL", "postgresql+asyncpg://legacy-db")

    assert database_url() == "postgresql+asyncpg://legacy-db"


async def test_create_engine_falls_back_to_configured_url(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_DATABASE_URL", "sqlite+aiosqlite://")

    engine = create_engine()

    assert isinstance(engine, AsyncEngine)
    await engine.dispose()


def test_ensure_utc_reattaches_utc_to_naive_values() -> None:
    naive = datetime(2026, 1, 1, 12, 0, 0)

    aware = ensure_utc(naive)

    assert aware.tzinfo is UTC
    assert aware == naive.replace(tzinfo=UTC)


def test_ensure_utc_converts_other_offsets_to_utc() -> None:
    shifted = datetime(2026, 1, 1, 13, 0, 0, tzinfo=timezone(timedelta(hours=1)))

    aware = ensure_utc(shifted)

    assert aware == datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
