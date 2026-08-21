"""OpenTelemetry tracing setup for the FlowOS API.

``setup_tracing`` configures a global :class:`TracerProvider` with an OTLP/HTTP
exporter when ``otel_endpoint`` is set and otherwise leaves tracing as a
no-op, so application code never needs to know whether a collector is attached.
:class:`TracingMiddleware` wraps every HTTP request in a server span and
:class:`OtelNodeTracer` wraps every node attempt in a child span.

Identifier discipline
---------------------

``trace_id`` here is the W3C trace id of the active span and nothing else. It
is *not* a workflow id, execution id, or correlation id — those identify
FlowOS domain objects and live in their own fields. See
``docs/observability.md`` for the full convention.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

if TYPE_CHECKING:
    from collections.abc import Iterator

    from starlette.types import ASGIApp, Message, Receive, Scope, Send

    from flowforge.config import Settings

#: Trace id value meaning "no active trace" in the OpenTelemetry API.
_INVALID_TRACE_ID = 0


def format_trace_id(span: trace.Span) -> str | None:
    """Return *span*'s W3C trace id as 32 lowercase hex characters, or ``None``.

    Returns ``None`` for a non-recording or invalid span, so callers propagate
    an honest "no trace" rather than a string of zeroes.
    """
    context = span.get_span_context()
    if context.trace_id == _INVALID_TRACE_ID:
        return None
    return format(context.trace_id, "032x")


class OtelNodeTracer:
    """:class:`~flowforge.application.ports.NodeTracer` backed by OpenTelemetry.

    Each node attempt becomes a span named ``node <node_type>`` carrying the
    workflow, execution, node and attempt identifiers as attributes, so an
    operator can answer "which execution caused this failure" and "how long did
    this node take" from the trace alone. No configuration values, inputs, or
    credentials are ever attached.
    """

    def __init__(self, tracer: trace.Tracer) -> None:
        self._tracer = tracer

    @contextmanager
    def attempt_span(
        self,
        *,
        node_type: str,
        node_id: str,
        node_name: str,
        workflow_id: str,
        execution_id: str,
        attempt: int,
    ) -> Iterator[str | None]:
        """Open a span for one node attempt, yielding its trace id."""
        with self._tracer.start_as_current_span(f"node {node_type}") as span:
            span.set_attribute("flowos.node.type", node_type)
            span.set_attribute("flowos.node.id", node_id)
            span.set_attribute("flowos.node.name", node_name)
            span.set_attribute("flowos.workflow.id", workflow_id)
            span.set_attribute("flowos.execution.id", execution_id)
            span.set_attribute("flowos.attempt", attempt)
            yield format_trace_id(span)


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
