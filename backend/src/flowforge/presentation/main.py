"""Composition root for the FlowOS API.

This module is the single place where the FastAPI application is assembled.
Routers and dependency providers are wired together here; individual routers
must never construct the application themselves. Concrete services default to
in-memory adapters and can be overridden for tests or alternate deployments;
a non-development environment (see :mod:`flowforge.config`) selects the
SQLAlchemy repositories and the ARQ-backed job queue instead.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from arq.connections import ArqRedis
from fastapi import FastAPI
from redis.asyncio import ConnectionPool

from flowforge import __version__
from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthService
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_SUCCEEDED,
    EventBus,
)
from flowforge.application.lifecycle import PluginLifecycleService
from flowforge.application.scheduler import Scheduler
from flowforge.config import Settings
from flowforge.infrastructure.db import create_engine, create_session_factory
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.persistence import (
    SqlAuditLogRepository,
    SqlCheckpointStore,
    SqlCredentialRepository,
    SqlExecutionRepository,
    SqlUserRepository,
    SqlWorkflowRepository,
)
from flowforge.infrastructure.plugins.discovery import EntryPointPluginDiscovery
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.node_binding import bind_entry_point_nodes
from flowforge.infrastructure.plugins.process_host import ProcessPluginHost
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.infrastructure.queue_arq import ArqJobQueue
from flowforge.infrastructure.rate_limit import SlidingWindowRateLimiter
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.repositories import (
    InMemoryAuditLogRepository,
    InMemoryCheckpointStore,
    InMemoryCredentialRepository,
    InMemoryExecutionRepository,
    InMemoryUserRepository,
    InMemoryWorkflowRepository,
    StoredCredentialProvider,
)
from flowforge.infrastructure.secrets import FernetSecretCipher
from flowforge.infrastructure.security import Argon2PasswordHasher, JwtTokenService
from flowforge.observability import (
    Metrics,
    PrometheusMiddleware,
    TracingMiddleware,
    configure_logging,
    setup_tracing,
)
from flowforge.presentation.api.audit import router as audit_router
from flowforge.presentation.api.auth import router as auth_router
from flowforge.presentation.api.credentials import router as credentials_router
from flowforge.presentation.api.executions import router as executions_router
from flowforge.presentation.api.health import router as health_router
from flowforge.presentation.api.nodes import router as nodes_router
from flowforge.presentation.api.observability import router as observability_router
from flowforge.presentation.api.runs import router as runs_router
from flowforge.presentation.api.streams import router as streams_router
from flowforge.presentation.api.webhooks import router as webhooks_router
from flowforge.presentation.api.workflows import router as workflows_router

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from flowforge.application.ports import (
        AuditLogRepository,
        CheckpointStore,
        CredentialRepository,
        ExecutionRepository,
        JobQueue,
        NodeRegistry,
        PasswordHasher,
        PluginDiscovery,
        PluginHost,
        UserRepository,
        WorkflowRepository,
    )
    from flowforge.domain.ids import PluginId

WORKER_POLL_INTERVAL_SECONDS = 0.05

logger = logging.getLogger(__name__)


class _ProductionResources:
    """Owns the database engine, Redis pool, and secret cipher of the production wiring.

    The engine and connection pool are constructed eagerly but neither connects
    until first use, so the application can be assembled synchronously; both
    are released when the FastAPI lifespan shuts down. An injected queue is
    owned by the caller and left untouched.
    """

    def __init__(self, settings: Settings, queue: JobQueue | None) -> None:
        database_url = settings.database_url
        redis_url = settings.redis_url
        if not database_url:
            raise ValueError("FLOWOS_DATABASE_URL is required in a non-development environment")
        if not redis_url:
            raise ValueError("FLOWOS_REDIS_URL is required in a non-development environment")
        if not settings.secret_encryption_key:
            raise ValueError(
                "FLOWOS_SECRET_ENCRYPTION_KEY is required in a non-development environment"
            )
        self._engine = create_engine(database_url)
        self.session_factory = create_session_factory(self._engine)
        self.secret_cipher = FernetSecretCipher(settings.secret_encryption_key)
        self._redis: ArqRedis | None = None
        if queue is None:
            self._redis = ArqRedis(pool_or_conn=ConnectionPool.from_url(redis_url))
            self.queue: JobQueue = ArqJobQueue(self._redis)
        else:
            self.queue = queue

    async def close(self) -> None:
        """Release the database engine and, if owned, the Redis pool."""
        if self._redis is not None:
            await self._redis.aclose(close_connection_pool=True)
        await self._engine.dispose()


def create_app(
    *,
    workflows: WorkflowRepository | None = None,
    executions: ExecutionRepository | None = None,
    checkpoints: CheckpointStore | None = None,
    scheduler: Scheduler | None = None,
    registry: NodeRegistry | None = None,
    queue: JobQueue | None = None,
    start_worker: bool = False,
    settings: Settings | None = None,
    hasher: PasswordHasher | None = None,
    plugin_directories: Sequence[str] | None = None,
    plugin_discovery: PluginDiscovery | None = None,
    plugin_host: PluginHost | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application.

    Args:
        workflows: Workflow repository; defaults to an in-memory store in
            development and the SQLAlchemy adapter in production.
        executions: Execution repository; defaults to an in-memory store in
            development and the SQLAlchemy adapter in production.
        checkpoints: Checkpoint store used to persist and resume execution
            checkpoints; defaults to an in-memory store in development and
            the SQLAlchemy adapter in production.
        scheduler: Job scheduler; defaults to one wired to the configured
            stores. When overridden, callers are responsible for keeping the
            scheduler's own dependencies consistent with the injected stores.
        registry: Authoritative node registry used by the scheduler and exposed
            through the ``/nodes`` endpoints; defaults to a capability-backed
            registry. When supplied, the caller owns execution resolution and
            the discovered plugins are not registered there.
        queue: Job queue used by the scheduler; defaults to the in-memory
            queue in development and the ARQ-backed queue in production.
        start_worker: When true, the application lifespan runs the job
            scheduler in the background until shutdown. Keep disabled in
            tests that drive the scheduler manually to avoid races.
        settings: Runtime settings; defaults to :meth:`Settings.from_env`.
            Non-development settings select the SQLAlchemy repositories and
            the ARQ-backed queue.
        hasher: Password hasher; defaults to :class:`Argon2PasswordHasher`.
            Tests and memory-constrained deployments can supply a tuned
            instance.
        plugin_directories: Directories scanned for plugin distributions at
            startup; defaults to :attr:`Settings.plugin_directories`.
        plugin_discovery: Plugin discovery adapter; defaults to
            :class:`~flowforge.infrastructure.plugins.discovery.EntryPointPluginDiscovery`.
        plugin_host: Plugin host owning each started plugin; defaults to an
            in-process host backed by *registry*. An out-of-process host is
            not wired yet.

    Returns:
        A fully assembled FastAPI application with all routers registered.

    Raises:
        ValueError: Production settings are missing ``FLOWOS_DATABASE_URL``
            or ``FLOWOS_REDIS_URL``.
    """
    settings = settings if settings is not None else Settings.from_env()
    configure_logging(settings)
    tracer = setup_tracing(settings)
    metrics = Metrics()
    capability_registry = CapabilityRegistry()
    entry_point_registry = EntryPointNodeRegistry()
    if registry is not None:
        authoritative_registry = registry
    else:
        bind_entry_point_nodes(capability_registry, entry_point_registry)
        authoritative_registry = capability_registry
    plugin_host = plugin_host or InProcessPluginHost(entry_point_registry)
    plugin_discovery = plugin_discovery or EntryPointPluginDiscovery()
    plugin_lifecycle = PluginLifecycleService(discovery=plugin_discovery, host=plugin_host)
    if isinstance(plugin_host, ProcessPluginHost):

        async def _on_plugin_crash(plugin_id: PluginId) -> None:
            capability_registry.unbind(plugin_id)
            await plugin_lifecycle.mark_failed(plugin_id, "plugin process terminated unexpectedly")

        plugin_host.attach_crash_handler(_on_plugin_crash)
    resolved_plugin_directories = (
        plugin_directories if plugin_directories is not None else settings.plugin_directories
    )
    event_bus = EventBus()
    for kind in (
        KIND_EXECUTION_SUCCEEDED,
        KIND_EXECUTION_FAILED,
        KIND_EXECUTION_CANCELLED,
    ):
        event_bus.subscribe(metrics.execution_finished, kind=kind)
    resources: _ProductionResources | None = None
    user_repository: UserRepository
    audit_log: AuditLogRepository
    credential_repository: CredentialRepository
    checkpoint_store: CheckpointStore
    if settings.use_production_infrastructure:
        resources = _ProductionResources(settings, queue)
        session_factory = resources.session_factory
        workflow_repository = workflows or SqlWorkflowRepository(session_factory)
        execution_repository = executions or SqlExecutionRepository(session_factory)
        checkpoint_store = checkpoints or SqlCheckpointStore(session_factory)
        user_repository = SqlUserRepository(session_factory)
        audit_log = SqlAuditLogRepository(session_factory)
        credential_repository = SqlCredentialRepository(session_factory, resources.secret_cipher)
        job_queue = resources.queue
    else:
        workflow_repository = workflows or InMemoryWorkflowRepository()
        execution_repository = executions or InMemoryExecutionRepository()
        checkpoint_store = checkpoints or InMemoryCheckpointStore()
        user_repository = InMemoryUserRepository()
        audit_log = InMemoryAuditLogRepository()
        credential_repository = InMemoryCredentialRepository()
        job_queue = queue if queue is not None else MemoryJobQueue()
    app_scheduler = scheduler or Scheduler(
        queue=job_queue,
        provider=workflow_repository,
        registry=authoritative_registry,
        executions=execution_repository,
        checkpoints=checkpoint_store,
        bus=event_bus,
        credential_provider=StoredCredentialProvider(credential_repository),
    )
    auth_service = AuthService(
        users=user_repository,
        hasher=hasher or Argon2PasswordHasher(),
        tokens=JwtTokenService(secret=settings.token_secret),
    )
    audit_service = AuditService(log=audit_log)
    rate_limiter = SlidingWindowRateLimiter()

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
        worker_task: asyncio.Task[None] | None = None
        try:
            identities = await plugin_lifecycle.discover(resolved_plugin_directories)
            if identities:
                logger.info("Discovered %d plugin capability(ies)", len(identities))
            await plugin_lifecycle.start_all(capability_registry)
        except Exception:
            await plugin_lifecycle.shutdown_all()
            raise
        if start_worker:
            worker_task = asyncio.create_task(
                app_scheduler.run_forever(poll_interval=WORKER_POLL_INTERVAL_SECONDS),
                name="flowos-job-worker",
            )
        try:
            yield
        finally:
            if worker_task is not None:
                worker_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker_task
            await plugin_lifecycle.shutdown_all()
            if resources is not None:
                await resources.close()

    app = FastAPI(title="FlowOS API", version=__version__, lifespan=_lifespan)
    app.state.workflows = workflow_repository
    app.state.executions = execution_repository
    app.state.checkpoints = checkpoint_store
    app.state.registry = authoritative_registry
    app.state.scheduler = app_scheduler
    app.state.queue = job_queue
    app.state.bus = event_bus
    app.state.plugins = plugin_lifecycle
    app.state.users = user_repository
    app.state.auth = auth_service
    app.state.audit = audit_service
    app.state.audit_log = audit_log
    app.state.credentials = credential_repository
    app.state.rate_limiter = rate_limiter
    app.state.metrics = metrics
    app.state.tracer = tracer
    app.add_middleware(TracingMiddleware, tracer=tracer)
    app.add_middleware(PrometheusMiddleware, metrics=metrics)
    app.include_router(health_router)
    app.include_router(observability_router)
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
