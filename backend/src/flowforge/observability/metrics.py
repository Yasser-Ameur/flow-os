"""Prometheus metrics for the FlowOS API.

A :class:`Metrics` instance owns an isolated ``CollectorRegistry`` so every
application gets its own counters instead of leaking global state between
instances. The HTTP middleware times requests, an event-bus subscriber tallies
execution outcomes, and the ``/metrics`` endpoint renders the registry in the
Prometheus text exposition format.
"""

from __future__ import annotations

import re
from time import perf_counter
from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Counter, Histogram, generate_latest

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

    from flowforge.application.events import ExecutionEvent

_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

_TERMINAL_EXECUTION_KINDS = ("execution.succeeded", "execution.failed", "execution.cancelled")


def normalize_path(path: str) -> str:
    """Collapse UUID path segments so metric cardinality stays bounded."""
    return _UUID.sub("{id}", path)


class Metrics:
    """Owns the counters and histograms of a single application instance."""

    def __init__(self) -> None:
        self._registry = CollectorRegistry()
        self._http_requests = Counter(
            "flowos_http_requests_total",
            "Total HTTP requests handled by the API.",
            ("method", "path", "status"),
            registry=self._registry,
        )
        self._http_duration = Histogram(
            "flowos_http_request_duration_seconds",
            "Duration of HTTP requests in seconds.",
            ("method", "path"),
            registry=self._registry,
        )
        self._executions_total = Counter(
            "flowos_executions_total",
            "Executions by terminal status.",
            ("status",),
            registry=self._registry,
        )

    @property
    def registry(self) -> CollectorRegistry:
        """The isolated registry rendered by the ``/metrics`` endpoint."""
        return self._registry

    def observe_request(
        self,
        *,
        method: str,
        path: str,
        status: int,
        duration_seconds: float,
    ) -> None:
        """Record one completed HTTP request."""
        self._http_requests.labels(method, path, str(status)).inc()
        self._http_duration.labels(method, path).observe(duration_seconds)

    async def execution_finished(self, event: ExecutionEvent) -> None:
        """Event-bus subscriber tallying a terminal execution outcome."""
        if event.kind not in _TERMINAL_EXECUTION_KINDS:
            return
        self._executions_total.labels(event.kind.removeprefix("execution.")).inc()

    def render(self) -> bytes:
        """Return the registry in Prometheus text exposition format."""
        return generate_latest(self._registry)


class PrometheusMiddleware:
    """ASGI middleware timing HTTP requests and recording their status codes."""

    def __init__(self, app: ASGIApp, metrics: Metrics) -> None:
        self._app = app
        self._metrics = metrics

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        start = perf_counter()
        status: dict[str, int] = {}

        async def _record(message: Message) -> None:
            if message["type"] == "http.response.start":
                status["code"] = int(message["status"])
            await send(message)

        try:
            await self._app(scope, receive, _record)
        except BaseException:
            status.setdefault("code", 500)
            raise
        finally:
            self._metrics.observe_request(
                method=scope["method"],
                path=normalize_path(scope["path"]),
                status=status.get("code", 500),
                duration_seconds=perf_counter() - start,
            )
