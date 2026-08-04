"""Tests for the runtime settings object."""

from __future__ import annotations

from flowforge.config import ENV_DEVELOPMENT, Settings


def test_from_env_reads_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("FLOWOS_ENV", "production")
    monkeypatch.setenv(
        "FLOWOS_DATABASE_URL", "postgresql+asyncpg://flowos:flowos@postgres:5432/flowos"
    )
    monkeypatch.setenv("FLOWOS_REDIS_URL", "redis://redis:6379/0")
    monkeypatch.setenv("FLOWOS_TOKEN_SECRET", "top-secret")
    monkeypatch.setenv("FLOWOS_SECRET_ENCRYPTION_KEY", "dev-key")

    settings = Settings.from_env()

    assert settings.env == "production"
    assert settings.database_url == "postgresql+asyncpg://flowos:flowos@postgres:5432/flowos"
    assert settings.redis_url == "redis://redis:6379/0"
    assert settings.token_secret == "top-secret"
    assert settings.secret_encryption_key == "dev-key"
    assert settings.use_production_infrastructure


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


def test_from_env_defaults_to_development(monkeypatch: object) -> None:
    for name in ("ENV", "DATABASE_URL", "REDIS_URL", "TOKEN_SECRET", "SECRET_ENCRYPTION_KEY"):
        monkeypatch.delenv(f"FLOWOS_{name}", raising=False)
        monkeypatch.delenv(f"FLOWFORGE_{name}", raising=False)

    settings = Settings.from_env()

    assert settings.env == ENV_DEVELOPMENT
    assert settings.database_url is None
    assert settings.redis_url is None
    assert settings.token_secret == "dev-secret-change-me-0123456789abcdef"
    assert settings.secret_encryption_key is None
    assert settings.use_production_infrastructure is False


def test_development_environment_stays_in_memory() -> None:
    assert Settings().use_production_infrastructure is False


def test_non_development_environment_requests_production_infrastructure() -> None:
    assert Settings(env="production").use_production_infrastructure is True
