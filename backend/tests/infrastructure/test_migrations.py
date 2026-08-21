"""Tests for the Alembic migration workflow.

Alembic drives its own event loop, so these are synchronous tests that run
``upgrade``/``downgrade`` against a temporary SQLite file. The
``FLOWOS_DATABASE_URL`` environment variable is pointed at the temporary
database so the migration environment resolves its URL through
:func:`flowforge.infrastructure.db.database_url` exactly as production does.
"""

from __future__ import annotations

import os
from pathlib import Path

from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from sqlalchemy import create_engine, inspect

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.infrastructure.db import Base

BACKEND_DIR = Path(__file__).resolve().parents[2]

EXPECTED_TABLES = frozenset(
    {
        "audit_events",
        "credentials",
        "execution_event_history",
        "executions",
        "users",
        "workflows",
    }
)


def _alembic_config() -> Config:
    config = Config(str(BACKEND_DIR / "alembic.ini"))
    config.set_main_option("script_location", str(BACKEND_DIR / "migrations"))
    return config


def _migrated_sqlite_url(tmp_path: Path, monkeypatch: object) -> str:
    database_file = tmp_path / "migrated.db"
    url = f"sqlite+aiosqlite:///{str(database_file).replace(os.sep, '/')}"
    monkeypatch.setenv("FLOWOS_DATABASE_URL", url)
    return url


def _sync_engine(url: str) -> object:
    return create_engine(url.replace("+aiosqlite", ""))


def test_upgrade_creates_expected_schema(tmp_path: Path, monkeypatch: object) -> None:
    url = _migrated_sqlite_url(tmp_path, monkeypatch)
    command.upgrade(_alembic_config(), "head")

    engine = _sync_engine(url)
    try:
        table_names = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert table_names >= EXPECTED_TABLES


def test_migrated_schema_matches_metadata(tmp_path: Path, monkeypatch: object) -> None:
    url = _migrated_sqlite_url(tmp_path, monkeypatch)
    command.upgrade(_alembic_config(), "head")

    engine = _sync_engine(url)
    try:
        with engine.connect() as connection:
            context = MigrationContext.configure(connection)
            diff = compare_metadata(context, Base.metadata)
    finally:
        engine.dispose()

    assert diff == []


def test_downgrade_removes_every_table(tmp_path: Path, monkeypatch: object) -> None:
    url = _migrated_sqlite_url(tmp_path, monkeypatch)
    command.upgrade(_alembic_config(), "head")
    command.downgrade(_alembic_config(), "base")

    engine = _sync_engine(url)
    try:
        table_names = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert EXPECTED_TABLES.isdisjoint(table_names)


def test_upgrade_downgrade_upgrade_round_trips(tmp_path: Path, monkeypatch: object) -> None:
    url = _migrated_sqlite_url(tmp_path, monkeypatch)
    config = _alembic_config()
    command.upgrade(config, "head")
    command.downgrade(config, "base")
    command.upgrade(config, "head")

    engine = _sync_engine(url)
    try:
        table_names = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert table_names >= EXPECTED_TABLES
