"""Composition root for the FlowForge API.

This module is the single place where the FastAPI application is assembled.
Routers and dependency providers are wired together here; individual routers
must never construct the application themselves.
"""

from __future__ import annotations

from fastapi import FastAPI

from flowforge import __version__
from flowforge.presentation.api.health import router as health_router


def create_app() -> FastAPI:
    """Create and configure the FastAPI application.

    Returns:
        A fully assembled FastAPI application with all routers registered.
    """
    app = FastAPI(title="FlowForge API", version=__version__)
    app.include_router(health_router)
    return app


app = create_app()
