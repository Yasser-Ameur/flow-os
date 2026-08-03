"""FastAPI dependency providers for engine services.

The composition root (:func:`flowforge.presentation.main.create_app`) stores
the concrete services on ``app.state``; these providers surface them to route
handlers through :func:`fastapi.Depends`, keeping routers free of
construction logic.

``from __future__ import annotations`` is intentionally absent: FastAPI
inspects these signatures at runtime and must be able to resolve every
annotation.
"""

from typing import cast

from fastapi import Request

from flowforge.application.ports import (
    ExecutionRepository,
    NodeRegistry,
    WorkflowRepository,
)
from flowforge.application.scheduler import Scheduler


def get_workflow_repository(request: Request) -> WorkflowRepository:
    """Return the configured workflow repository."""
    return cast("WorkflowRepository", request.app.state.workflows)


def get_execution_repository(request: Request) -> ExecutionRepository:
    """Return the configured execution repository."""
    return cast("ExecutionRepository", request.app.state.executions)


def get_scheduler(request: Request) -> Scheduler:
    """Return the configured job scheduler."""
    return cast("Scheduler", request.app.state.scheduler)


def get_node_registry(request: Request) -> NodeRegistry:
    """Return the configured node registry."""
    return cast("NodeRegistry", request.app.state.registry)
