"""Tests for the runtime settings object."""

from __future__ import annotations

import os
from datetime import timedelta

from flowforge.config import ENV_DEVELOPMENT, Settings


def test_from_env_reads_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_ENV", "production")
    monkeypatch.setenv(
        "FLOWOS_DATABASE_URL", "postgresql+asyncpg://flowos:flowos@postgres:5432/flowos"
    )
    monkeypatch.setenv("FLOWOS_REDIS_URL", "redis://redis:6379/0")
    monkeypatch.setenv("FLOWOS_TOKEN_SECRET", "top-secret")
    monkeypatch.setenv("FLOWOS_SECRET_ENCRYPTION_KEY", "dev-key")
    monkeypatch.setenv("FLOWOS_LOG_LEVEL", "debug")
    monkeypatch.setenv("FLOWOS_LOG_FORMAT", "json")
    monkeypatch.setenv("FLOWOS_OTEL_ENDPOINT", "http://collector:4318/v1/traces")
    monkeypatch.setenv("FLOWOS_OTEL_SERVICE_NAME", "flowos-test")
    monkeypatch.setenv("FLOWOS_PLUGIN_DIRECTORIES", "/plugins/a" + os.pathsep + "/plugins/b")

    settings = Settings.from_env()

    assert settings.env == "production"
    assert settings.database_url == "postgresql+asyncpg://flowos:flowos@postgres:5432/flowos"
    assert settings.redis_url == "redis://redis:6379/0"
    assert settings.token_secret == "top-secret"
    assert settings.secret_encryption_key == "dev-key"
    assert settings.use_production_infrastructure
    assert settings.log_level == "DEBUG"
    assert settings.log_format == "json"
    assert settings.json_logs
    assert settings.otel_endpoint == "http://collector:4318/v1/traces"
    assert settings.otel_service_name == "flowos-test"
    assert settings.plugin_directories == ("/plugins/a", "/plugins/b")


def test_start_worker_defaults_true(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_START_WORKER", raising=False)
    monkeypatch.delenv("FLOWFORGE_START_WORKER", raising=False)

    assert Settings.from_env().start_worker is True


def test_start_worker_false_disables_the_in_process_worker(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_START_WORKER", "false")

    assert Settings.from_env().start_worker is False


def test_start_worker_accepts_common_falsy_and_truthy_spellings(monkeypatch: object) -> None:
    for value in ("0", "no", "off", "False", "FALSE"):
        monkeypatch.setenv("FLOWOS_START_WORKER", value)
        assert Settings.from_env().start_worker is False

    for value in ("1", "yes", "on", "True", "true"):
        monkeypatch.setenv("FLOWOS_START_WORKER", value)
        assert Settings.from_env().start_worker is True


def test_execution_retention_defaults(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_EXECUTION_RETENTION_DAYS", raising=False)
    monkeypatch.delenv("FLOWOS_EXECUTION_RETENTION_MAX", raising=False)

    settings = Settings.from_env()

    assert settings.execution_retention_days == 30
    assert settings.execution_retention_max == 10000
    assert settings.execution_retention_max_age == timedelta(days=30)
    assert settings.execution_retention_max_count == 10000


def test_execution_retention_reads_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_EXECUTION_RETENTION_DAYS", "7")
    monkeypatch.setenv("FLOWOS_EXECUTION_RETENTION_MAX", "500")

    settings = Settings.from_env()

    assert settings.execution_retention_days == 7
    assert settings.execution_retention_max == 500
    assert settings.execution_retention_max_age == timedelta(days=7)
    assert settings.execution_retention_max_count == 500


def test_execution_retention_zero_disables_each_bound(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_EXECUTION_RETENTION_DAYS", "0")
    monkeypatch.setenv("FLOWOS_EXECUTION_RETENTION_MAX", "0")

    settings = Settings.from_env()

    assert settings.execution_retention_max_age is None
    assert settings.execution_retention_max_count is None


def test_execution_retention_falls_back_to_default_on_garbage(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_EXECUTION_RETENTION_DAYS", "not-a-number")

    settings = Settings.from_env()

    assert settings.execution_retention_days == 30


def test_from_env_falls_back_to_legacy_names(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_ENV", raising=False)
    monkeypatch.delenv("FLOWOS_DATABASE_URL", raising=False)
    monkeypatch.delenv("FLOWOS_REDIS_URL", raising=False)
    monkeypatch.delenv("FLOWOS_TOKEN_SECRET", raising=False)
    monkeypatch.setenv("FLOWFORGE_ENV", "production")
    monkeypatch.setenv("FLOWFORGE_DATABASE_URL", "postgresql+asyncpg://db")
    monkeypatch.setenv("FLOWFORGE_TOKEN_SECRET", "legacy-secret")

    settings = Settings.from_env()

    assert settings.env == "production"
    assert settings.database_url == "postgresql+asyncpg://db"
    assert settings.redis_url is None
    assert settings.token_secret == "legacy-secret"


def test_from_env_prefers_new_names_over_legacy(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_ENV", "production")
    monkeypatch.setenv("FLOWFORGE_ENV", "staging")

    settings = Settings.from_env()

    assert settings.env == "production"


def test_from_env_honors_standard_otel_variables(monkeypatch: object) -> None:
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/v1/traces")
    monkeypatch.setenv("OTEL_SERVICE_NAME", "from-standard-var")

    settings = Settings.from_env()

    assert settings.otel_endpoint == "http://collector:4318/v1/traces"
    assert settings.otel_service_name == "from-standard-var"


def test_json_logs_property_reflects_format() -> None:
    assert Settings(log_format="json").json_logs is True
    assert Settings(log_format="JSON").json_logs is True
    assert Settings(log_format="console").json_logs is False


def test_from_env_defaults_to_development(monkeypatch: object) -> None:
    for name in ("ENV", "DATABASE_URL", "REDIS_URL", "TOKEN_SECRET", "SECRET_ENCRYPTION_KEY"):
        monkeypatch.delenv(f"FLOWOS_{name}", raising=False)
        monkeypatch.delenv(f"FLOWFORGE_{name}", raising=False)
    monkeypatch.delenv("FLOWOS_PLUGIN_DIRECTORIES", raising=False)
    monkeypatch.delenv("FLOWFORGE_PLUGIN_DIRECTORIES", raising=False)

    settings = Settings.from_env()

    assert settings.env == ENV_DEVELOPMENT
    assert settings.database_url is None
    assert settings.redis_url is None
    assert settings.token_secret == "dev-secret-change-me-0123456789abcdef"
    assert settings.secret_encryption_key is None
    assert settings.use_production_infrastructure is False
    assert settings.log_level == "INFO"
    assert settings.log_format == "console"
    assert settings.otel_endpoint is None
    assert settings.otel_service_name == "flowos-api"
    assert settings.plugin_directories == ()


def test_from_env_ignores_empty_plugin_directory_parts(monkeypatch: object) -> None:
    directories = "a" + os.pathsep + os.pathsep + "b" + os.pathsep
    monkeypatch.setenv("FLOWOS_PLUGIN_DIRECTORIES", directories)
    assert Settings.from_env().plugin_directories == ("a", "b")


def test_from_env_falls_back_to_legacy_plugin_directories(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWOS_PLUGIN_DIRECTORIES", raising=False)
    monkeypatch.setenv("FLOWFORGE_PLUGIN_DIRECTORIES", "legacy-a" + os.pathsep + "legacy-b")
    assert Settings.from_env().plugin_directories == ("legacy-a", "legacy-b")


def test_development_environment_stays_in_memory() -> None:
    assert Settings().use_production_infrastructure is False


def test_non_development_environment_requests_production_infrastructure() -> None:
    assert Settings(env="production").use_production_infrastructure is True
