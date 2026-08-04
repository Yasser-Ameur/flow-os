"""Composition root for the FlowForge API.

This module is the single place where the FastAPI application is assembled.
Routers and dependency providers are wired together here; individual routers
must never construct the application themselves. Concrete services default to
in-memory adapters and can be overridden for tests or alternate deployments.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from fastapi import FastAPI

from flowforge import __version__
from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthService
from flowforge.application.events import EventBus
from flowforge.application.scheduler import Scheduler
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.rate_limit import SlidingWindowRateLimiter
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.repositories import (
    InMemoryAuditLogRepository,
    InMemoryCredentialRepository,
    InMemoryExecutionRepository,
    InMemoryUserRepository,
    InMemoryWorkflowRepository,
)
from flowforge.infrastructure.security import HmacTokenService, Pbkdf2PasswordHasher
from flowforge.presentation.api.audit import router as audit_router
from flowforge.presentation.api.auth import router as auth_router
from flowforge.presentation.api.credentials import router as credentials_router
from flowforge.presentation.api.executions import router as executions_router
from flowforge.presentation.api.health import router as health_router
from flowforge.presentation.api.nodes import router as nodes_router
from flowforge.presentation.api.runs import router as runs_router
from flowforge.presentation.api.streams import router as streams_router
from flowforge.presentation.api.webhooks import router as webhooks_router
from flowforge.presentation.api.workflows import router as workflows_router

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from flowforge.application.ports import (
        ExecutionRepository,
        NodeRegistry,
        WorkflowRepository,
    )

WORKER_POLL_INTERVAL_SECONDS = 0.05


def create_app(
    *,
    workflows: WorkflowRepository | None = None,
    executions: ExecutionRepository | None = None,
    scheduler: Scheduler | None = None,
    registry: NodeRegistry | None = None,
    start_worker: bool = False,
) -> FastAPI:
    """Create and configure the FastAPI application.

    Args:
        workflows: Workflow repository; defaults to an in-memory store.
        executions: Execution repository; defaults to an in-memory store.
        scheduler: Job scheduler; defaults to one wired to the in-memory
            stores. When overridden, callers are responsible for keeping the
            scheduler's own dependencies consistent with the injected stores.
        registry: Node registry used by the scheduler and exposed through
            the ``/nodes`` endpoints; defaults to entry-point discovery.
        start_worker: When true, the application lifespan runs the job
            scheduler in the background until shutdown. Keep disabled in
            tests that drive the scheduler manually to avoid races.

    Returns:
        A fully assembled FastAPI application with all routers registered.
    """
    workflow_repository = workflows or InMemoryWorkflowRepository()
    execution_repository = executions or InMemoryExecutionRepository()
    node_registry = registry or EntryPointNodeRegistry()
    event_bus = EventBus()
    app_scheduler = scheduler or Scheduler(
        queue=MemoryJobQueue(),
        provider=workflow_repository,
        registry=node_registry,
        executions=execution_repository,
        bus=event_bus,
    )
    user_repository = InMemoryUserRepository()
    auth_service = AuthService(
        users=user_repository,
        hasher=Pbkdf2PasswordHasher(),
        tokens=HmacTokenService(
            secret=os.environ.get("FLOWFORGE_TOKEN_SECRET", "dev-secret-change-me"),
        ),
    )
    audit_log = InMemoryAuditLogRepository()
    audit_service = AuditService(log=audit_log)
    credential_repository = InMemoryCredentialRepository()
    rate_limiter = SlidingWindowRateLimiter()

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
        worker_task: asyncio.Task[None] | None = None
        if start_worker:
            worker_task = asyncio.create_task(
                app_scheduler.run_forever(poll_interval=WORKER_POLL_INTERVAL_SECONDS),
                name="flowforge-job-worker",
            )
        yield
        if worker_task is not None:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task

    app = FastAPI(title="FlowForge API", version=__version__, lifespan=_lifespan)
    app.state.workflows = workflow_repository
    app.state.executions = execution_repository
    app.state.registry = node_registry
    app.state.scheduler = app_scheduler
    app.state.bus = event_bus
    app.state.users = user_repository
    app.state.auth = auth_service
    app.state.audit = audit_service
    app.state.credentials = credential_repository
    app.state.rate_limiter = rate_limiter
    app.include_router(health_router)
    app.include_router(auth_router)
    app.include_router(audit_router)
    app.include_router(credentials_router)
    app.include_router(workflows_router)
    app.include_router(executions_router)
    app.include_router(runs_router)
    app.include_router(nodes_router)
    app.include_router(webhooks_router)
    app.include_router(streams_router)
    return app


app = create_app(start_worker=True)
