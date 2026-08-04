"""Runtime configuration for the FlowForge service.

A lightweight, stdlib-only settings object built from the ``FLOWFORGE_*``
environment variables. The composition root (:func:`flowforge.presentation.main.create_app`)
decides which adapters to wire based on :attr:`Settings.use_production_infrastructure`;
nothing in the domain or application layers reads these settings.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

ENV_DEVELOPMENT = "development"

DEFAULT_TOKEN_SECRET = "dev-secret-change-me"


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
    """

    env: str = ENV_DEVELOPMENT
    database_url: str | None = None
    redis_url: str | None = None
    token_secret: str = DEFAULT_TOKEN_SECRET

    @property
    def use_production_infrastructure(self) -> bool:
        """Return whether the production infrastructure adapters are requested."""
        return self.env != ENV_DEVELOPMENT

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from the ``FLOWFORGE_*`` environment variables."""
        return cls(
            env=os.environ.get("FLOWFORGE_ENV", ENV_DEVELOPMENT),
            database_url=os.environ.get("FLOWFORGE_DATABASE_URL"),
            redis_url=os.environ.get("FLOWFORGE_REDIS_URL"),
            token_secret=os.environ.get("FLOWFORGE_TOKEN_SECRET", DEFAULT_TOKEN_SECRET),
        )


__all__ = ["ENV_DEVELOPMENT", "Settings"]
