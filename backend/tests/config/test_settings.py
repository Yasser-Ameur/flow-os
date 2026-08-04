"""Tests for the runtime settings object."""

from __future__ import annotations

from flowforge.config import ENV_DEVELOPMENT, Settings


def test_from_env_reads_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWFORGE_ENV", "production")
    monkeypatch.setenv(
        "FLOWFORGE_DATABASE_URL", "postgresql+asyncpg://flowforge:flowforge@postgres:5432/flowforge"
    )
    monkeypatch.setenv("FLOWFORGE_REDIS_URL", "redis://redis:6379/0")
    monkeypatch.setenv("FLOWFORGE_TOKEN_SECRET", "top-secret")

    settings = Settings.from_env()

    assert settings.env == "production"
    assert (
        settings.database_url == "postgresql+asyncpg://flowforge:flowforge@postgres:5432/flowforge"
    )
    assert settings.redis_url == "redis://redis:6379/0"
    assert settings.token_secret == "top-secret"
    assert settings.use_production_infrastructure


def test_from_env_defaults_to_development(monkeypatch: object) -> None:
    monkeypatch.delenv("FLOWFORGE_ENV", raising=False)
    monkeypatch.delenv("FLOWFORGE_DATABASE_URL", raising=False)
    monkeypatch.delenv("FLOWFORGE_REDIS_URL", raising=False)
    monkeypatch.delenv("FLOWFORGE_TOKEN_SECRET", raising=False)

    settings = Settings.from_env()

    assert settings.env == ENV_DEVELOPMENT
    assert settings.database_url is None
    assert settings.redis_url is None
    assert settings.token_secret == "dev-secret-change-me"
    assert settings.use_production_infrastructure is False


def test_development_environment_stays_in_memory() -> None:
    assert Settings().use_production_infrastructure is False


def test_non_development_environment_requests_production_infrastructure() -> None:
    assert Settings(env="production").use_production_infrastructure is True
