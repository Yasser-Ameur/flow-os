"""Tests for wiring the production infrastructure into the API.

Production settings select the SQLAlchemy repositories and the ARQ-backed job
queue; the default (development) settings keep the in-memory adapters that the
rest of the presentation suite relies on.
"""

from __future__ import annotations

from uuid import uuid4

import fakeredis.aioredis
import pytest
from arq.connections import ArqRedis

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.config import Settings
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.db import Base, create_engine
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.persistence import (
    SqlAuditLogRepository,
    SqlCredentialRepository,
    SqlExecutionRepository,
    SqlUserRepository,
    SqlWorkflowRepository,
)
from flowforge.infrastructure.queue_arq import ArqJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryAuditLogRepository,
    InMemoryCredentialRepository,
    InMemoryExecutionRepository,
    InMemoryUserRepository,
    InMemoryWorkflowRepository,
)
from flowforge.presentation.main import create_app
from flowforge_sdk import NodeContext, NodeResult

ENCRYPTION_KEY = "4zRaDQdNzbGm8MCLEkQ0Qvq1GDA3GkXloi4p-EMvQ7M="


def _workflow() -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


class NoopRunner:
    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class NoopRegistry:
    def get(self, node_type: str) -> NoopRunner:
        return NoopRunner()

    def __contains__(self, node_type: object) -> bool:
        return True

    def list(self) -> list[NoopRunner]:
        return [NoopRunner()]


def test_production_settings_wire_sql_repositories_and_arq_queue() -> None:
    app = create_app(
        settings=Settings(
            env="production",
            database_url="sqlite+aiosqlite://",
            redis_url="redis://localhost:6379/0",
            secret_encryption_key=ENCRYPTION_KEY,
        )
    )

    assert isinstance(app.state.workflows, SqlWorkflowRepository)
    assert isinstance(app.state.executions, SqlExecutionRepository)
    assert isinstance(app.state.users, SqlUserRepository)
    assert isinstance(app.state.credentials, SqlCredentialRepository)
    assert isinstance(app.state.audit_log, SqlAuditLogRepository)
    assert isinstance(app.state.queue, ArqJobQueue)


def test_production_settings_require_database_url() -> None:
    with pytest.raises(ValueError, match="FLOWOS_DATABASE_URL"):
        create_app(settings=Settings(env="production"))


def test_production_settings_require_redis_url() -> None:
    with pytest.raises(ValueError, match="FLOWOS_REDIS_URL"):
        create_app(settings=Settings(env="production", database_url="sqlite+aiosqlite://"))


def test_production_settings_require_encryption_key() -> None:
    with pytest.raises(ValueError, match="FLOWOS_SECRET_ENCRYPTION_KEY"):
        create_app(
            settings=Settings(
                env="production",
                database_url="sqlite+aiosqlite://",
                redis_url="redis://localhost:6379/0",
            )
        )


def test_development_settings_keep_in_memory_defaults() -> None:
    app = create_app()

    assert isinstance(app.state.workflows, InMemoryWorkflowRepository)
    assert isinstance(app.state.executions, InMemoryExecutionRepository)
    assert isinstance(app.state.users, InMemoryUserRepository)
    assert isinstance(app.state.credentials, InMemoryCredentialRepository)
    assert isinstance(app.state.audit_log, InMemoryAuditLogRepository)
    assert isinstance(app.state.queue, MemoryJobQueue)


def test_queue_override_is_used_in_development() -> None:
    queue = MemoryJobQueue()

    app = create_app(queue=queue)

    assert app.state.queue is queue


@pytest.mark.asyncio
async def test_production_lifespan_owns_and_closes_queue() -> None:
    app = create_app(
        settings=Settings(
            env="production",
            database_url="sqlite+aiosqlite://",
            redis_url="redis://localhost:6379/0",
            secret_encryption_key=ENCRYPTION_KEY,
        )
    )

    async with app.router.lifespan_context(app):
        assert isinstance(app.state.queue, ArqJobQueue)


@pytest.mark.asyncio
async def test_production_app_runs_workflow_end_to_end(tmp_path: object) -> None:
    database_file = tmp_path / "app.db"
    url = f"sqlite+aiosqlite:///{database_file.as_posix()}"
    engine = create_engine(url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    await engine.dispose()

    fake = fakeredis.aioredis.FakeRedis()
    redis = ArqRedis(pool_or_conn=fake.connection_pool)
    queue = ArqJobQueue(redis)

    app = create_app(
        settings=Settings(
            env="production",
            database_url=url,
            redis_url="redis://localhost:6379/0",
            secret_encryption_key=ENCRYPTION_KEY,
        ),
        queue=queue,
        registry=NoopRegistry(),
    )

    async with app.router.lifespan_context(app):
        workflow = _workflow()
        await app.state.workflows.save(workflow)
        execution_id = ExecutionId(uuid4())

        job_id = await app.state.scheduler.submit(
            workflow_id=workflow.id,
            payload={"x": 1},
            execution_id=execution_id,
        )
        assert job_id

        processed = await app.state.scheduler.run_one()
        assert processed is True

        state = await app.state.executions.get(execution_id)
        assert state.status is ExecutionStatus.SUCCEEDED

    await redis.aclose(close_connection_pool=True)
