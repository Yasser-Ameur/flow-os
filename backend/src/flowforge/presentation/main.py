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
from collections.abc import Mapping
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING
from uuid import UUID

from arq.connections import ArqRedis
from fastapi import FastAPI
from redis.asyncio import ConnectionPool

from flowforge import __version__
from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthService
from flowforge.application.error_workflows import ErrorWorkflowTrigger
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_JOB_FAILED,
    KIND_JOB_SUCCEEDED,
    KIND_PLUGIN_LOG,
    KIND_PLUGIN_PROGRESS,
    KIND_PLUGIN_STATUS,
    EventBus,
    EventHistoryStore,
    ExecutionEvent,
    safe_debug_value,
)
from flowforge.application.lifecycle import PluginLifecycleService
from flowforge.application.oauth2 import (
    ClientCredentialsExchanger,
    OAuth2ResolvingCredentialProvider,
)
from flowforge.application.retention import ExecutionRetention
from flowforge.application.scheduler import Scheduler
from flowforge.application.schedules import ScheduleDispatcher
from flowforge.application.wait_deadlines import WaitDeadlineSweeper
from flowforge.application.workflow_call_completion import WorkflowCallCompletion
from flowforge.application.workflow_calls import SchedulerWorkflowInvoker
from flowforge.config import Settings
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.resources import ConcurrencyLimits, PluginResourcePolicy
from flowforge.infrastructure.db import create_engine, create_session_factory
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.nodes.workflow_call import WorkflowCallNode
from flowforge.infrastructure.persistence import (
    SqlAuditLogRepository,
    SqlCheckpointStore,
    SqlCredentialRepository,
    SqlExecutionRepository,
    SqlScheduleRepository,
    SqlUserRepository,
    SqlWorkflowRepository,
)
from flowforge.infrastructure.plugins.discovery import EntryPointPluginDiscovery
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.isolation import capability_distributions
from flowforge.infrastructure.plugins.node_binding import bind_entry_point_nodes
from flowforge.infrastructure.plugins.process_host import ProcessPluginHost
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.infrastructure.plugins.routing import RuntimeRoutingPluginHost
from flowforge.infrastructure.queue_arq import ArqJobQueue
from flowforge.infrastructure.rate_limit import RedisRateLimiter, SlidingWindowRateLimiter
from flowforge.infrastructure.readiness import database_probe, redis_probe
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.repositories import (
    InMemoryAuditLogRepository,
    InMemoryCheckpointStore,
    InMemoryCredentialRepository,
    InMemoryExecutionRepository,
    InMemoryScheduleRepository,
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
from flowforge.observability.tracing import OtelNodeTracer
from flowforge.presentation.api.audit import router as audit_router
from flowforge.presentation.api.auth import router as auth_router
from flowforge.presentation.api.credentials import router as credentials_router
from flowforge.presentation.api.executions import router as executions_router
from flowforge.presentation.api.health import router as health_router
from flowforge.presentation.api.nodes import router as nodes_router
from flowforge.presentation.api.oauth2 import router as oauth2_router
from flowforge.presentation.api.observability import router as observability_router
from flowforge.presentation.api.plugins import router as plugins_router
from flowforge.presentation.api.runs import router as runs_router
from flowforge.presentation.api.schedules import router as schedules_router
from flowforge.presentation.api.streams import router as streams_router
from flowforge.presentation.api.webhooks import router as webhooks_router
from flowforge.presentation.api.workflows import router as workflows_router
from flowforge_contracts.capability import RuntimeKind

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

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
    from flowforge.application.schedules import ScheduleRepository
    from flowforge.domain.ids import PluginId
    from flowforge.domain.policies import RestartPolicy

WORKER_POLL_INTERVAL_SECONDS = 0.05

logger = logging.getLogger(__name__)


def _plugin_notification_event(type_: str, params: Mapping[str, object]) -> ExecutionEvent | None:
    """Translate a scoped plugin diagnostic into an execution event.

    Process notifications are untrusted input. Only notifications carrying
    valid workflow and execution UUIDs are published, preventing one plugin's
    diagnostics from leaking into every connected execution stream. The
    payload is bounded and redacted before it enters replay history.
    """
    nested = params.get("event")
    payload = nested if isinstance(nested, Mapping) else params
    raw_type = type_.strip().lower()
    if raw_type == "event":
        raw_type = str(payload.get("type", "status")).strip().lower()
    if raw_type == "progress":
        kind = KIND_PLUGIN_PROGRESS
    elif raw_type in {"log", "warning", "error"}:
        kind = KIND_PLUGIN_LOG
    elif raw_type in {"status", "completion", "completed"}:
        kind = KIND_PLUGIN_STATUS
    else:
        return None

    raw_execution_id = payload.get("execution_id", params.get("execution_id"))
    raw_workflow_id = payload.get("workflow_id", params.get("workflow_id"))
    try:
        execution_id = ExecutionId(UUID(str(raw_execution_id)))
        workflow_id = WorkflowId(UUID(str(raw_workflow_id)))
    except (TypeError, ValueError, AttributeError):
        logger.warning("ignoring unscoped plugin %s notification", raw_type)
        return None

    raw_node_id = payload.get("node_id", params.get("node_id"))
    node_id = NodeId(raw_node_id) if isinstance(raw_node_id, str) and raw_node_id else None
    raw_attempt = payload.get("attempt", params.get("attempt"))
    attempt = (
        raw_attempt if isinstance(raw_attempt, int) and not isinstance(raw_attempt, bool) else None
    )
    raw_reason = payload.get("message") or payload.get("status")
    bounded_reason = safe_debug_value(raw_reason) if raw_reason is not None else None
    reason = str(bounded_reason) if bounded_reason is not None else None
    return ExecutionEvent(
        kind=kind,
        execution_id=execution_id,
        workflow_id=workflow_id,
        node_id=node_id,
        attempt=attempt,
        reason=reason,
        output=safe_debug_value(payload),
    )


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
    restart_policy: RestartPolicy | None = None,
    concurrency: ConcurrencyLimits | None = None,
    plugin_resources: PluginResourcePolicy | None = None,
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
            startup; defaults to :attr:`Settings.plugin_directories`. Empty
            means "no directory restriction" — every installed distribution
            publishing a capability is discovered.
        plugin_discovery: Plugin discovery adapter; defaults to
            :class:`~flowforge.infrastructure.plugins.discovery.EntryPointPluginDiscovery`.
        plugin_host: Plugin host owning each started plugin; defaults to a
            :class:`~flowforge.infrastructure.plugins.routing.RuntimeRoutingPluginHost`
            that routes each plugin to the runtime its manifest declares.
            Pass an explicit host to override that routing entirely; crash
            handling is wired automatically whenever a process host is
            reachable.
        concurrency: Bounds on simultaneous node attempts across this worker;
            defaults to a global cap so a wide fan-out cannot exhaust memory
            or overwhelm a plugin.
        plugin_resources: Per-plugin resource limits (concurrency, execution
            deadline, message sizes). Limits the runtime cannot enforce are
            reported as delegated rather than silently claimed.
        restart_policy: How a crashed plugin is recovered; defaults to bounded
            exponential backoff with a restart budget. Pass
            ``RestartPolicy(enabled=False)`` to make a crash terminal, which
            suits deployments where an external supervisor owns recovery.

    Returns:
        A fully assembled FastAPI application with all routers registered.

    Raises:
        ValueError: Production settings are missing ``FLOWOS_DATABASE_URL``
            or ``FLOWOS_REDIS_URL``.
        NodeBindingError: A built-in node type cannot be registered (for
            example two installed distributions claim the same node type).
    """
    settings = settings if settings is not None else Settings.from_env()
    configure_logging(settings)
    tracer = setup_tracing(settings)
    metrics = Metrics()
    capability_registry = CapabilityRegistry(
        observer=metrics.observe_plugin_execution,
        resources=plugin_resources or PluginResourcePolicy(),
    )
    # Distributions that publish a capability manifest are owned by the plugin
    # lifecycle: discovered, validated, isolated, then bound. Excluding them
    # from the simple entry-point path is what keeps a single execution
    # authority — otherwise both mechanisms would claim the same node types
    # and whichever ran first would silently win.
    capability_owned = capability_distributions()
    entry_point_registry = EntryPointNodeRegistry(exclude_distributions=capability_owned)
    if registry is not None:
        authoritative_registry = registry
    else:
        bind_entry_point_nodes(capability_registry, entry_point_registry)
        authoritative_registry = capability_registry
    # Honour each manifest's declared runtime rather than forcing every plugin
    # into whichever host happens to be wired. A capability that asks for
    # process isolation gets it; one that asks for in-process hosting avoids
    # paying for a subprocess.
    process_host = ProcessPluginHost()
    plugin_host = plugin_host or RuntimeRoutingPluginHost(
        {
            RuntimeKind.IN_PROCESS: InProcessPluginHost(),
            RuntimeKind.PROCESS: process_host,
        }
    )
    plugin_discovery = plugin_discovery or EntryPointPluginDiscovery()
    plugin_lifecycle = PluginLifecycleService(
        discovery=plugin_discovery,
        host=plugin_host,
        restart_policy=restart_policy,
        bindings=capability_registry,
        observer=metrics,
    )
    crash_source = plugin_host if isinstance(plugin_host, ProcessPluginHost) else None
    if isinstance(plugin_host, RuntimeRoutingPluginHost):
        routed = plugin_host.host_for(RuntimeKind.PROCESS)
        crash_source = routed if isinstance(routed, ProcessPluginHost) else None
    if crash_source is not None:

        async def _on_plugin_crash(plugin_id: PluginId) -> None:
            # Unbind first: from this moment no execution can be dispatched to
            # the dead process. Only then does the supervisor decide whether to
            # restart it or give up.
            capability_registry.unbind(plugin_id)
            metrics.observe_plugin_crash(capability=_capability_of(plugin_lifecycle, plugin_id))
            await plugin_lifecycle.handle_crash(plugin_id, "plugin process terminated unexpectedly")

        crash_source.attach_crash_handler(_on_plugin_crash)
    resolved_plugin_directories = (
        plugin_directories if plugin_directories is not None else settings.plugin_directories
    )
    resources: _ProductionResources | None = None
    user_repository: UserRepository
    audit_log: AuditLogRepository
    credential_repository: CredentialRepository
    checkpoint_store: CheckpointStore
    schedule_repository: ScheduleRepository
    if settings.use_production_infrastructure:
        resources = _ProductionResources(settings, queue)
        session_factory = resources.session_factory
        workflow_repository = workflows or SqlWorkflowRepository(session_factory)
        execution_repository = executions or SqlExecutionRepository(session_factory)
        checkpoint_store = checkpoints or SqlCheckpointStore(session_factory)
        user_repository = SqlUserRepository(session_factory)
        audit_log = SqlAuditLogRepository(session_factory)
        credential_repository = SqlCredentialRepository(session_factory, resources.secret_cipher)
        schedule_repository = SqlScheduleRepository(session_factory)
        job_queue = resources.queue
    else:
        workflow_repository = workflows or InMemoryWorkflowRepository()
        execution_repository = executions or InMemoryExecutionRepository()
        checkpoint_store = checkpoints or InMemoryCheckpointStore()
        user_repository = InMemoryUserRepository()
        audit_log = InMemoryAuditLogRepository()
        credential_repository = InMemoryCredentialRepository()
        schedule_repository = InMemoryScheduleRepository()
        job_queue = queue if queue is not None else MemoryJobQueue()
    event_store = (
        execution_repository if isinstance(execution_repository, EventHistoryStore) else None
    )
    event_bus = EventBus(history_store=event_store)
    for kind in (
        KIND_EXECUTION_SUCCEEDED,
        KIND_EXECUTION_FAILED,
        KIND_EXECUTION_CANCELLED,
    ):
        event_bus.subscribe(metrics.execution_finished, kind=kind)
    if crash_source is not None:

        async def _on_plugin_notification(type_: str, params: Mapping[str, object]) -> None:
            event = _plugin_notification_event(type_, params)
            if event is not None:
                await event_bus.publish(event)

        crash_source.attach_notification_handler(_on_plugin_notification)
    app_scheduler = scheduler or Scheduler(
        queue=job_queue,
        provider=workflow_repository,
        registry=authoritative_registry,
        executions=execution_repository,
        checkpoints=checkpoint_store,
        bus=event_bus,
        credential_provider=OAuth2ResolvingCredentialProvider(
            StoredCredentialProvider(credential_repository),
            credential_repository,
            ClientCredentialsExchanger(),
        ),
        tracer=OtelNodeTracer(tracer),
        concurrency=concurrency or ConcurrencyLimits(),
    )
    # `core.workflow.call` cannot receive the scheduler through its
    # constructor -- the registry builds every node with no arguments -- so
    # it is handed one through this class-level seam instead, mirroring how
    # the executor injects credentials and the tracer through NodeContext.
    # One process hosts one composition root (this function runs once per
    # `create_app` call), so a bare class attribute is safe here the way a
    # module-level singleton would be; it is reset to `None` in `_lifespan`'s
    # `finally` below so a second `create_app` in the same process (as
    # every multi-app test does) does not leave a stale scheduler wired in
    # after the app it belonged to has shut down.
    WorkflowCallNode.invoker = SchedulerWorkflowInvoker(app_scheduler)
    # `core.workflow.call` (wait: true) suspends the parent instead of
    # polling for the child -- this subscriber is what wakes it back up when
    # the child reaches a terminal status. Subscribed on job.succeeded/
    # job.failed rather than execution.succeeded/execution.failed/
    # execution.cancelled -- see the module docstring for why the latter
    # race the executions row this subscriber reads.
    workflow_call_completion = WorkflowCallCompletion(execution_repository, app_scheduler)
    for kind in (KIND_JOB_SUCCEEDED, KIND_JOB_FAILED):
        event_bus.subscribe(workflow_call_completion.handle, kind=kind)
    # Failure has somewhere to go: a workflow may name an error workflow that
    # starts on execution.failed. A subscriber, not executor code.
    error_workflows = ErrorWorkflowTrigger(workflow_repository, app_scheduler, execution_repository)
    event_bus.subscribe(error_workflows.handle, kind=KIND_EXECUTION_FAILED)
    auth_service = AuthService(
        users=user_repository,
        hasher=hasher or Argon2PasswordHasher(),
        tokens=JwtTokenService(secret=settings.token_secret),
    )
    audit_service = AuditService(log=audit_log)
    # Limits are per replica unless they live in Redis; with Redis every API
    # replica shares one count, which is what docs/api.md promises.
    rate_limiter = (
        RedisRateLimiter(resources._redis)
        if resources is not None and resources._redis is not None
        else SlidingWindowRateLimiter()
    )
    readiness_checks: list[Callable[[], Awaitable[None]]] = []
    if resources is not None:
        readiness_checks.append(database_probe(resources._engine))
        if resources._redis is not None:
            readiness_checks.append(redis_probe(resources._redis))

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
        worker_task: asyncio.Task[None] | None = None
        dispatcher_task: asyncio.Task[None] | None = None
        retention_task: asyncio.Task[None] | None = None
        sweeper_task: asyncio.Task[None] | None = None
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
            # Cron fires wherever a worker runs; claim_due is a compare-and-swap
            # on next_run_at, so N workers fire each schedule once, not N times.
            dispatcher_task = asyncio.create_task(
                ScheduleDispatcher(schedule_repository, app_scheduler).run_forever(),
                name="flowos-schedule-dispatcher",
            )
            retention_task = asyncio.create_task(
                ExecutionRetention(
                    execution_repository,
                    max_age=settings.execution_retention_max_age,
                    max_count=settings.execution_retention_max_count,
                ).run_forever(),
                name="flowos-execution-retention",
            )
            # A wait with a deadline is resumed or failed by whichever worker
            # claims it first; the claim is the same row compare-and-swap the
            # resume route uses, so a deadline fires once.
            sweeper_task = asyncio.create_task(
                WaitDeadlineSweeper(execution_repository, app_scheduler).run_forever(),
                name="flowos-wait-deadline-sweeper",
            )
        try:
            yield
        finally:
            for task in (sweeper_task, retention_task, dispatcher_task, worker_task):
                if task is not None:
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
            # This app's scheduler must not outlive it: a second `create_app`
            # in the same process (every test that builds more than one app)
            # would otherwise find `WorkflowCallNode.invoker` still pointing
            # at a scheduler whose workers just stopped.
            WorkflowCallNode.invoker = None
            await plugin_lifecycle.shutdown_all()
            if resources is not None:
                await resources.close()

    app = FastAPI(title="FlowOS API", version=__version__, lifespan=_lifespan)
    app.state.settings = settings
    app.state.workflows = workflow_repository
    app.state.schedules = schedule_repository
    app.state.executions = execution_repository
    app.state.checkpoints = checkpoint_store
    app.state.registry = authoritative_registry
    app.state.scheduler = app_scheduler
    app.state.queue = job_queue
    app.state.bus = event_bus
    app.state.plugins = plugin_lifecycle
    app.state.plugin_host = plugin_host
    app.state.users = user_repository
    app.state.auth = auth_service
    app.state.audit = audit_service
    app.state.audit_log = audit_log
    app.state.credentials = credential_repository
    app.state.rate_limiter = rate_limiter
    app.state.readiness_checks = tuple(readiness_checks)
    app.state.metrics = metrics
    app.state.tracer = tracer
    app.add_middleware(TracingMiddleware, tracer=tracer)
    app.add_middleware(PrometheusMiddleware, metrics=metrics)
    app.include_router(health_router)
    app.include_router(observability_router)
    app.include_router(auth_router)
    app.include_router(audit_router)
    app.include_router(credentials_router)
    app.include_router(oauth2_router)
    app.include_router(workflows_router)
    app.include_router(schedules_router)
    app.include_router(executions_router)
    app.include_router(runs_router)
    app.include_router(nodes_router)
    app.include_router(plugins_router)
    app.include_router(webhooks_router)
    app.include_router(streams_router)
    return app


def _capability_of(lifecycle: PluginLifecycleService, plugin_id: PluginId) -> str:
    """Return the capability id of a plugin, for metric labelling."""
    for state in lifecycle.plugins:
        if state.plugin_id == plugin_id:
            return str(state.capability_id)
    return "unknown"


app = create_app(start_worker=Settings.from_env().start_worker)
