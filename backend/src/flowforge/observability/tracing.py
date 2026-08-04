"""OpenTelemetry tracing setup for the FlowOS API.

``setup_tracing`` configures a global :class:`TracerProvider` with an OTLP/HTTP
exporter when ``otel_endpoint`` is set and otherwise leaves tracing as a
no-op, so application code never needs to know whether a collector is attached.
:class:`TracingMiddleware` wraps every HTTP request in a server span.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

    from flowforge.config import Settings


def setup_tracing(settings: Settings) -> trace.Tracer:
    """Return the service tracer, configuring OTLP export when configured.

    Without ``settings.otel_endpoint`` the global API keeps its built-in no-op
    provider, so the returned tracer records nothing and adds no overhead.
    """
    tracer_name = settings.otel_service_name
    if not settings.otel_endpoint:
        return trace.get_tracer(tracer_name)
    provider = TracerProvider(resource=Resource.create({SERVICE_NAME: settings.otel_service_name}))
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=settings.otel_endpoint))
    )
    trace.set_tracer_provider(provider)
    return trace.get_tracer(tracer_name)


class TracingMiddleware:
    """ASGI middleware wrapping each HTTP request in a server span."""

    def __init__(self, app: ASGIApp, tracer: trace.Tracer) -> None:
        self._app = app
        self._tracer = tracer

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        status: dict[str, int] = {}

        async def _record(message: Message) -> None:
            if message["type"] == "http.response.start":
                status["code"] = int(message["status"])
            await send(message)

        with self._tracer.start_as_current_span(f"{scope['method']} {scope['path']}") as span:
            span.set_attribute("http.method", scope["method"])
            span.set_attribute("http.target", scope["path"])
            try:
                await self._app(scope, receive, _record)
            except BaseException:
                span.set_attribute("http.status_code", status.get("code", 500))
                raise
            span.set_attribute("http.status_code", status.get("code", 500))
