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

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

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
        # Plugin dispatch is labelled by capability and node type only. An
        # execution id would be unbounded cardinality; the failing execution is
        # recoverable from the trace and the plugin's error field instead.
        self._plugin_executions = Counter(
            "flowos_plugin_executions_total",
            "Node executions dispatched to a plugin, by outcome.",
            ("capability", "node_type", "outcome"),
            registry=self._registry,
        )
        self._plugin_duration = Histogram(
            "flowos_plugin_execution_duration_seconds",
            "Duration of node executions dispatched to a plugin, in seconds.",
            ("capability", "node_type"),
            registry=self._registry,
        )
        # Lifecycle counters are labelled by capability only. Crash and restart
        # rates are a property of the plugin, not of any one node type, and a
        # crash-looping plugin would otherwise smear across its node labels.
        self._plugin_starts = Counter(
            "flowos_plugin_start_total",
            "Plugin instances that reached READY.",
            ("capability",),
            registry=self._registry,
        )
        self._plugin_crashes = Counter(
            "flowos_plugin_crash_total",
            "Plugin processes that died unexpectedly.",
            ("capability",),
            registry=self._registry,
        )
        self._plugin_restarts = Counter(
            "flowos_plugin_restart_total",
            "Restarts performed by the plugin supervisor.",
            ("capability",),
            registry=self._registry,
        )
        self._plugin_ready = Gauge(
            "flowos_plugin_ready",
            "1 when a capability is bound and able to accept work, 0 otherwise.",
            ("capability",),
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

    def plugin_ready(self, *, capability: str, restarted: bool) -> None:
        """Record a plugin instance reaching READY.

        Satisfies :class:`~flowforge.application.ports.PluginLifecycleObserver`,
        so the lifecycle service reports transitions without knowing about
        Prometheus.
        """
        self._plugin_starts.labels(capability).inc()
        if restarted:
            self._plugin_restarts.labels(capability).inc()
        self._plugin_ready.labels(capability).set(1.0)

    def plugin_unavailable(self, *, capability: str) -> None:
        """Record a plugin no longer able to accept work."""
        self._plugin_ready.labels(capability).set(0.0)

    def observe_plugin_crash(self, *, capability: str) -> None:
        """Record a plugin process dying unexpectedly.

        Separate from :meth:`plugin_unavailable` because a crash is a distinct
        event from becoming unavailable: a clean shutdown is the latter without
        the former, and an alert on crash rate must not fire on deploys.
        """
        self._plugin_crashes.labels(capability).inc()
        self._plugin_ready.labels(capability).set(0.0)

    def observe_plugin_execution(
        self,
        *,
        capability: str,
        node_type: str,
        outcome: str,
        duration_seconds: float,
    ) -> None:
        """Record one node execution dispatched to a plugin.

        ``outcome`` is ``"succeeded"``, ``"failed"`` (the node returned a
        failure), or ``"errored"`` (the dispatch itself raised — a transport
        or protocol problem rather than a node-level one). Keeping the two
        apart is what lets an operator tell "this integration is rejecting my
        input" from "this plugin is unhealthy".
        """
        self._plugin_executions.labels(capability, node_type, outcome).inc()
        self._plugin_duration.labels(capability, node_type).observe(duration_seconds)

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
