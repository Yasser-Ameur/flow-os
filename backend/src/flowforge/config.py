"""Runtime configuration for the FlowOS service.

A lightweight, stdlib-only settings object built from the ``FLOWOS_*``
environment variables. The legacy ``FLOWFORGE_*`` names remain accepted as a
fallback so existing deployments keep working. The composition root
(:func:`flowforge.presentation.main.create_app`) decides which adapters to wire
based on :attr:`Settings.use_production_infrastructure`; nothing in the domain
or application layers reads these settings.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta

ENV_DEVELOPMENT = "development"

DEFAULT_TOKEN_SECRET = "dev-secret-change-me-0123456789abcdef"


@dataclass(frozen=True, slots=True)
class Settings:
    """Application runtime settings.

    Attributes:
        env: Deployment environment. Anything other than ``development``
            selects the SQLAlchemy/Redis production adapters; ``development``
            keeps the in-memory defaults so the API runs out of the box.
        database_url: SQLAlchemy async URL. PostgreSQL
            (``postgresql+asyncpg://...``) in production; a local SQLite file
            for SQL-backed local runs.
        redis_url: ``redis://`` URL backing the ARQ job queue.
        token_secret: HMAC signing secret for bearer tokens.
        secret_encryption_key: Base64 Fernet key used to encrypt credential
            payloads at rest. Required in non-development environments.
        log_level: Root logging level for the service.
        log_format: ``console`` for pretty development output, ``json`` for
            structured logs consumed by log aggregators.
        otel_endpoint: OpenTelemetry OTLP/HTTP collector endpoint. When unset,
            tracing runs as a no-op and no spans are exported.
        otel_service_name: Service name reported in exported trace resources.
        plugin_directories: Filesystem directories scanned for plugin
            distributions at startup (an :class:`os.pathsep`-separated list in
            the ``PLUGIN_DIRECTORIES`` environment variable).
        start_worker: Whether the API process should run the job worker in
            its own lifespan (``START_WORKER``, default ``True``). Set to
            ``False`` when the worker runs as its own scaled-out process
            (``flowforge worker``) so the API does not also poll the queue.
        execution_retention_days: How many days of terminal execution history
            to keep (``EXECUTION_RETENTION_DAYS``, default ``30``); ``0``
            disables age-based pruning entirely.
        execution_retention_max: How many terminal executions to keep, oldest
            pruned first (``EXECUTION_RETENTION_MAX``, default ``10000``);
            ``0`` disables count-based pruning entirely.
        public_url: Base URL of the deployed frontend, used to build the
            OAuth2 authorization-code ``redirect_uri`` and the browser
            redirect targets after the ``/oauth2/callback`` completes
            (``PUBLIC_URL``, default ``http://localhost:5173``).
    """

    env: str = ENV_DEVELOPMENT
    database_url: str | None = None
    redis_url: str | None = None
    token_secret: str = DEFAULT_TOKEN_SECRET
    secret_encryption_key: str | None = None
    log_level: str = "INFO"
    log_format: str = "console"
    otel_endpoint: str | None = None
    otel_service_name: str = "flowos-api"
    plugin_directories: tuple[str, ...] = ()
    start_worker: bool = True
    execution_retention_days: int = 30
    execution_retention_max: int = 10000
    public_url: str = "http://localhost:5173"

    @property
    def use_production_infrastructure(self) -> bool:
        """Return whether the production infrastructure adapters are requested."""
        return self.env != ENV_DEVELOPMENT

    @property
    def json_logs(self) -> bool:
        """Return whether logs should be rendered as structured JSON."""
        return self.log_format.lower() == "json"

    @property
    def execution_retention_max_age(self) -> timedelta | None:
        """Return the age bound for execution pruning, or ``None`` if disabled."""
        if self.execution_retention_days <= 0:
            return None
        return timedelta(days=self.execution_retention_days)

    @property
    def execution_retention_max_count(self) -> int | None:
        """Return the count bound for execution pruning, or ``None`` if disabled."""
        return self.execution_retention_max if self.execution_retention_max > 0 else None

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from the ``FLOWOS_*`` environment variables.

        The legacy ``FLOWFORGE_*`` names are honored as a fallback for
        existing deployments.
        """
        return cls(
            env=env_value("ENV") or ENV_DEVELOPMENT,
            database_url=env_value("DATABASE_URL"),
            redis_url=env_value("REDIS_URL"),
            token_secret=env_value("TOKEN_SECRET") or DEFAULT_TOKEN_SECRET,
            secret_encryption_key=env_value("SECRET_ENCRYPTION_KEY"),
            log_level=(env_value("LOG_LEVEL") or "INFO").upper(),
            log_format=env_value("LOG_FORMAT") or "console",
            otel_endpoint=env_value("OTEL_ENDPOINT")
            or os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"),
            otel_service_name=env_value("OTEL_SERVICE_NAME")
            or os.environ.get("OTEL_SERVICE_NAME")
            or "flowos-api",
            plugin_directories=tuple(
                part for part in (env_value("PLUGIN_DIRECTORIES") or "").split(os.pathsep) if part
            ),
            start_worker=_env_bool("START_WORKER", default=True),
            execution_retention_days=_env_int("EXECUTION_RETENTION_DAYS", default=30),
            execution_retention_max=_env_int("EXECUTION_RETENTION_MAX", default=10000),
            public_url=env_value("PUBLIC_URL") or "http://localhost:5173",
        )


def _env_bool(name: str, *, default: bool) -> bool:
    """Parse a boolean ``FLOWOS_*`` environment variable.

    Accepts ``true``/``false`` case-insensitively, plus ``1``/``0``; any
    other value falls back to *default*.
    """
    raw = env_value(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("false", "0", "no", "off")


def _env_int(name: str, *, default: int) -> int:
    """Parse an integer ``FLOWOS_*`` environment variable.

    Falls back to *default* when unset or unparseable, so a malformed value
    degrades to the documented default rather than crashing startup.
    """
    raw = env_value(name)
    if raw is None:
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def env_value(name: str, default: str | None = None) -> str | None:
    """Read environment variable *name*, preferring the ``FLOWOS_`` prefix.

    Falls back to the legacy ``FLOWFORGE_`` prefix so existing deployments
    keep working during the brand transition.
    """
    for prefix in ("FLOWOS_", "FLOWFORGE_"):
        value = os.environ.get(f"{prefix}{name}")
        if value is not None:
            return value
    return default


__all__ = ["ENV_DEVELOPMENT", "Settings", "env_value"]
