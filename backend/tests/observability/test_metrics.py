"""Tests for the Prometheus metrics registry and HTTP middleware."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from httpx import ASGITransport, AsyncClient

from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    ExecutionEvent,
)
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.observability.metrics import Metrics, normalize_path
from flowforge.presentation.main import create_app


def test_normalize_path_collapses_uuid_segments() -> None:
    raw = "/workflows/123e4567-e89b-12d3-a456-426614174000/executions"
    assert normalize_path(raw) == "/workflows/{id}/executions"
    assert normalize_path("/health") == "/health"
    assert normalize_path("/workflows/1/executions") == "/workflows/1/executions"


async def test_execution_finished_tallies_terminal_outcomes() -> None:
    metrics = Metrics()

    await metrics.execution_finished(_event(KIND_EXECUTION_SUCCEEDED))
    await metrics.execution_finished(_event(KIND_EXECUTION_SUCCEEDED))
    await metrics.execution_finished(_event(KIND_EXECUTION_FAILED))
    await metrics.execution_finished(_event(KIND_EXECUTION_CANCELLED))
    await metrics.execution_finished(_event(KIND_EXECUTION_STARTED))

    assert (
        metrics.registry.get_sample_value("flowos_executions_total", labels={"status": "succeeded"})
        == 2
    )
    assert (
        metrics.registry.get_sample_value("flowos_executions_total", labels={"status": "failed"})
        == 1
    )
    assert (
        metrics.registry.get_sample_value("flowos_executions_total", labels={"status": "cancelled"})
        == 1
    )
    assert (
        metrics.registry.get_sample_value("flowos_executions_total", labels={"status": "started"})
        is None
    )


async def test_observe_request_records_counter_and_histogram() -> None:
    metrics = Metrics()

    metrics.observe_request(method="GET", path="/health", status=200, duration_seconds=0.01)
    metrics.observe_request(method="GET", path="/health", status=200, duration_seconds=0.02)
    metrics.observe_request(method="POST", path="/workflows", status=201, duration_seconds=0.05)

    assert (
        metrics.registry.get_sample_value(
            "flowos_http_requests_total",
            labels={"method": "GET", "path": "/health", "status": "200"},
        )
        == 2
    )
    assert (
        metrics.registry.get_sample_value(
            "flowos_http_requests_total",
            labels={"method": "POST", "path": "/workflows", "status": "201"},
        )
        == 1
    )
    rendered = metrics.render().decode()
    assert "flowos_http_request_duration_seconds_bucket" in rendered


async def test_metrics_endpoint_renders_registry_and_records_requests() -> None:
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/metrics")

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")
        body = response.text
        assert "flowos_http_requests_total" in body
        assert "flowos_http_request_duration_seconds" in body

        await client.get(f"/workflows/{uuid4()}")

        refresh = await client.get("/metrics")
        assert 'path="/workflows/{id}"' in refresh.text


async def test_execution_metrics_flow_through_event_bus() -> None:
    app = create_app()
    event = _event(KIND_EXECUTION_SUCCEEDED)

    await app.state.bus.publish(event)

    assert (
        app.state.metrics.registry.get_sample_value(
            "flowos_executions_total", labels={"status": "succeeded"}
        )
        == 1
    )


def _event(kind: str) -> ExecutionEvent:
    return ExecutionEvent(
        kind=kind,
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        timestamp=datetime.now(UTC),
    )
