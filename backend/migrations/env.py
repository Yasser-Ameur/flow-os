"""Alembic migration environment for FlowOS.

Uses the async SQLAlchemy engine so one environment serves local SQLite
(``aiosqlite``) and production PostgreSQL (``asyncpg``). The database URL is
resolved through :func:`flowforge.infrastructure.db.database_url`, keeping the
single source of truth in the application code rather than duplicating it here.
"""

from __future__ import annotations

import asyncio
from logging.config import fileConfig
from typing import TYPE_CHECKING

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import async_engine_from_config

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.infrastructure.db import Base, database_url

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

config = context.config

if config.config_file_name is not None:
    # Keep application loggers enabled when migrations run in-process (e.g.
    # ``alembic.command`` in tests): fileConfig would otherwise disable every
    # pre-existing logger for the life of the process.
    fileConfig(config.config_file_name, disable_existing_loggers=False)

config.set_main_option("sqlalchemy.url", database_url())
target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Emit the DDL as SQL without a live connection (``--sql`` mode)."""
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """Run migrations against a sync connection inside the async engine."""
    context.configure(connection=connection, target_metadata=target_metadata, compare_type=True)

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """Run migrations against the async engine, adapted to a sync context."""
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """Run migrations in the "live" (connected) mode."""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
