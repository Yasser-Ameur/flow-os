"""Tests for the OpenTelemetry tracing setup and request middleware."""

from __future__ import annotations

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from flowforge.config import Settings
from flowforge.observability.tracing import TracingMiddleware, setup_tracing


def test_setup_tracing_without_endpoint_uses_noop_tracer() -> None:
    tracer = setup_tracing(Settings())

    with tracer.start_as_current_span("noop") as span:
        assert span.is_recording() is False


def test_setup_tracing_with_endpoint_configures_sdk_provider(monkeypatch: object) -> None:
    monkeypatch.setattr(OTLPSpanExporter, "export", lambda self, spans: None)
    tracer = setup_tracing(Settings(otel_endpoint="http://localhost:4318/v1/traces"))
    try:
        assert isinstance(trace.get_tracer_provider(), TracerProvider)
        with tracer.start_as_current_span("probe") as span:
            assert span.is_recording() is True
    finally:
        current = trace.get_tracer_provider()
        if isinstance(current, TracerProvider):
            current.shutdown()
        trace.set_tracer_provider(trace.ProxyTracerProvider())


def test_tracing_middleware_records_request_span() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    inner = Starlette(
        routes=[Route("/ping", lambda request: PlainTextResponse("pong"))],
    )
    app = TracingMiddleware(inner, provider.get_tracer("flowos-test"))
    try:
        response = TestClient(app).get("/ping")

        assert response.status_code == 200
        spans = exporter.get_finished_spans()
        assert len(spans) == 1
        span = spans[0]
        assert span.name == "GET /ping"
        assert span.attributes["http.method"] == "GET"
        assert span.attributes["http.status_code"] == 200
        assert span.attributes["http.target"] == "/ping"
    finally:
        provider.shutdown()
