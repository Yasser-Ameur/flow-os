"""Composition root for the FlowForge API.

This module is the single place where the FastAPI application is assembled.
Routers and dependency providers are wired together here; individual routers
must never construct the application themselves. Concrete services default to
in-memory adapters and can be overridden for tests or alternate deployments.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import FastAPI

from flowforge import __version__
from flowforge.application.scheduler import Scheduler
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.repositories import (
    InMemoryExecutionRepository,
    InMemoryWorkflowRepository,
)
from flowforge.presentation.api.executions import router as executions_router
from flowforge.presentation.api.health import router as health_router
from flowforge.presentation.api.runs import router as runs_router
from flowforge.presentation.api.workflows import router as workflows_router

if TYPE_CHECKING:
    from flowforge.application.ports import ExecutionRepository, WorkflowRepository


def create_app(
    *,
    workflows: WorkflowRepository | None = None,
    executions: ExecutionRepository | None = None,
    scheduler: Scheduler | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application.

    Args:
        workflows: Workflow repository; defaults to an in-memory store.
        executions: Execution repository; defaults to an in-memory store.
        scheduler: Job scheduler; defaults to one wired to the in-memory
            stores. When overridden, callers are responsible for keeping the
            scheduler's own dependencies consistent with the injected stores.

    Returns:
        A fully assembled FastAPI application with all routers registered.
    """
    workflow_repository = workflows or InMemoryWorkflowRepository()
    execution_repository = executions or InMemoryExecutionRepository()
    app_scheduler = scheduler or Scheduler(
        queue=MemoryJobQueue(),
        provider=workflow_repository,
        registry=EntryPointNodeRegistry(),
        executions=execution_repository,
    )
    app = FastAPI(title="FlowForge API", version=__version__)
    app.state.workflows = workflow_repository
    app.state.executions = execution_repository
    app.state.scheduler = app_scheduler
    app.include_router(health_router)
    app.include_router(workflows_router)
    app.include_router(executions_router)
    app.include_router(runs_router)
    return app


app = create_app()
