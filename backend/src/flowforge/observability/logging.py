"""Structured logging configuration built on structlog.

``configure_logging`` wires the application and its web stack through structlog
so every event carries structured key-value data instead of free-form
messages. Development renders human-readable console output; ``json`` (or any
non-development deployment) emits JSON lines suitable for log aggregators.

The configuration is process-global and idempotent: repeated calls only adjust
the renderer and level, so tests can build many applications safely.
"""

from __future__ import annotations

import logging
import sys
from typing import TYPE_CHECKING

import structlog

if TYPE_CHECKING:
    from structlog.typing import Processor

    from flowforge.config import Settings

_NAMESPACED_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")

_SHARED_PROCESSORS: list[Processor] = [
    structlog.contextvars.merge_contextvars,
    structlog.processors.add_log_level,
    structlog.processors.TimeStamper(fmt="iso", utc=True),
    structlog.processors.StackInfoRenderer(),
    structlog.processors.format_exc_info,
]


def configure_logging(settings: Settings) -> None:
    """Configure structlog and the standard-library loggers at ``settings.log_level``.

    Standard-library loggers used by the stack are routed through structlog's
    processor pipeline, so existing ``logging.getLogger`` call sites emit the
    same structured records as :func:`structlog.get_logger`.
    """
    level = logging.getLevelNamesMapping().get(settings.log_level.upper(), logging.INFO)

    renderer: Processor = (
        structlog.processors.JSONRenderer()
        if settings.json_logs
        else structlog.dev.ConsoleRenderer(colors=False)
    )

    structlog.configure(
        processors=[*_SHARED_PROCESSORS, renderer],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=_SHARED_PROCESSORS,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
    for name in _NAMESPACED_LOGGERS:
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.addHandler(handler)
        logger.propagate = False
        logger.setLevel(level)
