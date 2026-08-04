"""Tests for the structlog-based logging configuration."""

from __future__ import annotations

import logging

import structlog

from flowforge.config import Settings
from flowforge.observability.logging import configure_logging


def test_console_renderer_selected_by_default() -> None:
    configure_logging(Settings(log_format="console", log_level="INFO"))

    config = structlog.get_config()

    assert isinstance(config["processors"][-1], structlog.dev.ConsoleRenderer)
    assert logging.getLogger().level == logging.INFO


def test_json_renderer_selected_and_level_applied() -> None:
    configure_logging(Settings(log_format="json", log_level="DEBUG"))

    config = structlog.get_config()

    assert isinstance(config["processors"][-1], structlog.processors.JSONRenderer)
    assert logging.getLogger().level == logging.DEBUG


def test_unknown_level_falls_back_to_info() -> None:
    configure_logging(Settings(log_level="LOUD"))

    assert logging.getLogger().level == logging.INFO


def test_events_carry_structured_fields() -> None:
    configure_logging(Settings(log_format="json"))
    with structlog.testing.capture_logs() as captured:
        structlog.get_logger("flowos.test").info("workflow.created", workflow_id="wf-1")

    assert len(captured) == 1
    event = captured[0]
    assert event["event"] == "workflow.created"
    assert event["workflow_id"] == "wf-1"


def test_stdlib_loggers_are_routed_through_structlog() -> None:
    configure_logging(Settings(log_format="json", log_level="INFO"))

    formatters = [handler.formatter for handler in logging.getLogger().handlers]

    assert any(
        isinstance(formatter, structlog.stdlib.ProcessorFormatter) for formatter in formatters
    )
