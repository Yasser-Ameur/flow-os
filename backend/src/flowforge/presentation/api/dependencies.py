"""FastAPI dependency providers for engine services.

The composition root (:func:`flowforge.presentation.main.create_app`) stores
the concrete services on ``app.state``; these providers surface them to route
handlers through :func:`fastapi.Depends`, keeping routers free of
construction logic.

``from __future__ import annotations`` is intentionally absent: FastAPI
inspects these signatures at runtime and must be able to resolve every
annotation.
"""

from collections.abc import Awaitable, Callable
from typing import cast

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer

from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthenticationError, AuthService
from flowforge.application.lifecycle import PluginLifecycleService
from flowforge.application.ports import (
    CredentialRepository,
    ExecutionRepository,
    NodeRegistry,
    RateLimiter,
    WorkflowRepository,
)
from flowforge.application.scheduler import Scheduler
from flowforge.domain.audit import AuditAction, AuditOutcome
from flowforge.domain.identity import Permission, User
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.observability.metrics import Metrics

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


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


def get_plugin_lifecycle(request: Request) -> PluginLifecycleService:
    """Return the plugin lifecycle service owning discovery and health."""
    return cast("PluginLifecycleService", request.app.state.plugins)


def get_capability_registry(request: Request) -> CapabilityRegistry | None:
    """Return the capability registry, or ``None`` if another registry is wired.

    ``create_app`` accepts an injected node registry for tests and alternate
    deployments; plugin *binding* state only exists when the capability
    registry is the authority, so callers must handle its absence.
    """
    registry = request.app.state.registry
    return registry if isinstance(registry, CapabilityRegistry) else None


def get_auth_service(request: Request) -> AuthService:
    """Return the configured authentication service."""
    return cast("AuthService", request.app.state.auth)


def get_audit_service(request: Request) -> AuditService:
    """Return the configured audit service."""
    return cast("AuditService", request.app.state.audit)


def get_credential_repository(request: Request) -> CredentialRepository:
    """Return the configured credential repository."""
    return cast("CredentialRepository", request.app.state.credentials)


def get_rate_limiter(request: Request) -> RateLimiter:
    """Return the shared rate limiter."""
    return cast("RateLimiter", request.app.state.rate_limiter)


def get_metrics(request: Request) -> Metrics:
    """Return the application's Prometheus metrics registry."""
    return cast("Metrics", request.app.state.metrics)


async def get_current_user(
    token: str = Depends(oauth2_scheme),
    auth: AuthService = Depends(get_auth_service),
) -> User:
    """Resolve the presented bearer token to an authenticated user.

    The OAuth2 password-bearer scheme extracts the ``Authorization: Bearer``
    header and answers missing credentials with a ``401`` plus a
    ``WWW-Authenticate`` header. A present but invalid token is rejected
    here.

    Raises:
        HTTPException: 401 when the token is absent or does not resolve to a
            current, active user.
    """
    try:
        return await auth.user_from_token(token)
    except AuthenticationError:
        raise HTTPException(
            status_code=401,
            detail="invalid or expired token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from None


def require_permission(permission: Permission) -> Callable[..., Awaitable[User]]:
    """Return a FastAPI dependency enforcing ``permission`` for the current user.

    Denials are written to the audit log so authorization failures leave a
    traceable trail.
    """

    async def dependency(
        current_user: User = Depends(get_current_user),
        audit: AuditService = Depends(get_audit_service),
    ) -> User:
        if not current_user.has_permission(permission):
            await audit.record(
                action=AuditAction.ACCESS_DENIED,
                resource_type="permission",
                actor_id=current_user.id,
                resource_id=permission.value,
                outcome=AuditOutcome.DENIED,
            )
            raise HTTPException(
                status_code=403,
                detail=f"missing permission: {permission.value}",
            )
        return current_user

    return dependency


def _client_key(request: Request) -> str:
    """Return a stable caller key (the peer IP address)."""
    client = request.client
    return client.host if client is not None else "unknown"


def rate_limited(*, limit: int, window_seconds: float) -> Callable[..., Awaitable[None]]:
    """Return a FastAPI dependency enforcing a per-client rate budget.

    Keys are the client IP address, so every caller gets an independent
    ``limit`` of requests per ``window_seconds``. Denied requests are audited
    and answered with ``429`` plus a ``Retry-After`` header.
    """

    async def dependency(
        request: Request,
        limiter: RateLimiter = Depends(get_rate_limiter),
        audit: AuditService = Depends(get_audit_service),
    ) -> None:
        key = _client_key(request)
        if not await limiter.allow(key, limit=limit, window_seconds=window_seconds):
            await audit.record(
                action=AuditAction.RATE_LIMITED,
                resource_type="endpoint",
                actor_id=None,
                resource_id=request.url.path,
                outcome=AuditOutcome.DENIED,
                detail={"key": key},
            )
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="rate limit exceeded",
                headers={"Retry-After": str(int(window_seconds))},
            )

    return dependency
