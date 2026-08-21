"""NotiFly notification orchestration nodes for FlowOS.

Each node performs one REST call against a NotiFly instance and exposes the
response as node outputs. The engine interpolates ``{{ workflow.key }}``
placeholders in configuration strings before a node runs, so ``api_key``,
``base_url``, ``notification_id`` and the notification body fields may
reference run payload data.

Nodes fail with a descriptive :class:`NodeResult.failure` when a configuration
value is malformed, the endpoint is unreachable, or NotiFly answers with a
non-2xx status. The poll node never fails on a non-terminal status: it returns
a ``terminal`` flag so downstream branches can react to the outcome.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Mapping

import httpx

from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeEffect,
    NodeManifest,
    NodeResult,
    resolve_endpoint,
)

#: Operator-configured NotiFly endpoint. Workflow configuration may point a
#: node elsewhere, but only at this host, a host the operator declared in
#: ``NOTIFLY_ALLOWED_HOSTS``, or a public address — see
#: :func:`~flowforge_sdk.resolve_endpoint`.
DEFAULT_BASE_URL = os.environ.get("NOTIFLY_URL", "http://127.0.0.1:8000")
#: Extra hosts the operator allows a workflow to target, comma-separated.
ALLOWED_HOSTS = tuple(
    part.strip() for part in os.environ.get("NOTIFLY_ALLOWED_HOSTS", "").split(",") if part.strip()
)
REQUEST_TIMEOUT_SECONDS = 10.0
_ALLOWED_CHANNELS = frozenset({"email", "slack", "discord", "teams", "webhook"})
TERMINAL_STATUSES = frozenset({"sent", "partial", "failed", "cancelled"})
_CREDENTIAL_REQUIREMENT = CredentialRequirementSpec(
    name="notifly.api_key",
    credential_type="api_key",
    purpose="NotiFly application API key",
    scopes=("value",),
)


class NotiFlyError(Exception):
    """Raised when a NotiFly request cannot be completed."""


def _error_detail(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text or "unknown error"
    if isinstance(body, Mapping):
        detail = body.get("detail")
        if isinstance(detail, str) and detail.strip():
            return detail
    return "unknown error"


def _client(transport: httpx.AsyncBaseTransport | None) -> httpx.AsyncClient:
    """Build an HTTP client with the node's request timeout applied."""
    return httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(REQUEST_TIMEOUT_SECONDS))


async def _request(
    client: httpx.AsyncClient,
    *,
    base_url: str,
    path: str,
    headers: Mapping[str, str],
    method: str = "GET",
    payload: object | None = None,
) -> object:
    """Perform one request on *client* and return the parsed response."""
    try:
        response = await client.request(
            method, f"{base_url}{path}", json=payload, headers=dict(headers)
        )
    except httpx.HTTPError as exc:
        raise NotiFlyError(f"notifly request failed: {exc}") from None
    if response.status_code < 200 or response.status_code >= 300:
        raise NotiFlyError(
            f"notifly returned HTTP {response.status_code}: {_error_detail(response)}"
        )
    try:
        return response.json()
    except ValueError as exc:
        raise NotiFlyError(f"notifly returned invalid JSON: {exc}") from None


async def _call(
    *,
    base_url: str,
    path: str,
    headers: Mapping[str, str],
    method: str = "GET",
    payload: object | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> object:
    """Perform a single request against NotiFly on a throwaway client.

    Nodes that issue exactly one request per run use this; a node that issues
    many (see :class:`PollNode`) opens one client for the whole run instead so
    it does not reconnect on every request.
    """
    async with _client(transport) as client:
        return await _request(
            client,
            base_url=base_url,
            path=path,
            headers=headers,
            method=method,
            payload=payload,
        )


def _base_url(config: Mapping[str, object]) -> str:
    """Resolve and validate the NotiFly base URL from node configuration.

    Workflow-authored configuration must not be able to aim an authenticated
    integration node at an arbitrary internal address; only the operator's own
    endpoint, operator-declared hosts, and public addresses are reachable.
    """
    return resolve_endpoint(
        config.get("base_url"), default=DEFAULT_BASE_URL, allowed_hosts=ALLOWED_HOSTS
    )


def _string(config: Mapping[str, object], key: str) -> str:
    """Return a required, non-empty string configuration value."""
    raw = config.get(key)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    raise ValueError(f"config key {key!r} must be a non-empty string")


def _optional_string(config: Mapping[str, object], key: str) -> str | None:
    """Return an optional string configuration value (``None`` when absent)."""
    raw = config.get(key)
    if raw is None:
        return None
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    raise ValueError(f"config key {key!r} must be a non-empty string")


def _optional_mapping(config: Mapping[str, object], key: str) -> Mapping[str, object] | None:
    """Return an optional object configuration value (``None`` when absent)."""
    raw = config.get(key)
    if raw is None:
        return None
    if isinstance(raw, Mapping):
        return raw
    raise ValueError(f"config key {key!r} must be an object")


def _positive_number(config: Mapping[str, object], key: str, default: float) -> float:
    """Return a number configuration value that is greater than zero."""
    raw = config.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"config key {key!r} must be a number")
    value = float(raw)
    if value <= 0:
        raise ValueError(f"config key {key!r} must be > 0")
    return value


def _api_key(config: Mapping[str, object], credentials: Mapping[str, object]) -> str:
    """Resolve the NotiFly API key from the node's injected credentials.

    The resolved ``notifly.api_key`` credential is authoritative; the plain
    ``api_key`` config value is only a fallback for contexts without a
    credential provider. Resolved secrets are never written to outputs.
    """
    credential = credentials.get("notifly.api_key")
    if isinstance(credential, Mapping):
        value = credential.get("value")
        if isinstance(value, str) and value.strip():
            return value.strip()
    return _string(config, "api_key")


def _traceparent(trace_id: str | None) -> str | None:
    """Return a W3C ``traceparent`` header value for *trace_id*, if usable.

    NotiFly records the incoming trace so a notification can be correlated
    with the FlowOS run that produced it. The span id is synthesized from the
    trace id because the node does not own a span of its own on the wire; the
    ``01`` flag marks the trace as sampled.
    """
    if trace_id is None or len(trace_id) != 32:
        return None
    try:
        int(trace_id, 16)
    except ValueError:
        return None
    return f"00-{trace_id}-{trace_id[:16]}-01"


def _correlation_id(context: NodeContext) -> str:
    """Resolve the correlation id NotiFly should echo back for this node.

    An explicit ``correlation_id`` in the node configuration wins, so a
    workflow can adopt an external system's identifier. Otherwise the node's
    own :attr:`~flowforge_sdk.NodeContext.correlation_id` is used: stable
    across retries, distinct between nodes of the same run.
    """
    configured = _optional_string(context.config, "correlation_id")
    return configured if configured is not None else context.correlation_id


def _headers(
    api_key: str,
    *,
    idempotency_key: str | None = None,
    correlation_id: str | None = None,
    trace_id: str | None = None,
) -> dict[str, str]:
    """Build the NotiFly authentication and correlation headers."""
    headers = {"X-Notifly-Key": api_key}
    if correlation_id is not None:
        headers["X-Correlation-ID"] = correlation_id
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    traceparent = _traceparent(trace_id)
    if traceparent is not None:
        headers["traceparent"] = traceparent
    return headers


def _notification_outputs(
    payload: Mapping[str, object],
) -> tuple[Mapping[str, object], list[object]]:
    notification = payload.get("notification")
    deliveries = payload.get("deliveries")
    if not isinstance(notification, Mapping):
        raise NotiFlyError("notifly returned an unexpected payload: missing 'notification'")
    if not isinstance(deliveries, list):
        raise NotiFlyError("notifly returned an unexpected payload: missing 'deliveries'")
    return notification, deliveries


class SendNode(BaseNode):
    """Sends a notification through NotiFly and returns its delivery status."""

    manifest = NodeManifest(
        node_type="notifly.send",
        display_name="NotiFly Send",
        description="Sends a notification through NotiFly and returns its delivery status.",
        category="notifly",
        icon="send",
        version="1.0.0",
        output_keys=("notification", "deliveries", "notification_id", "status", "correlation_id"),
        required_credentials=(_CREDENTIAL_REQUIREMENT,),
        config_schema={
            "event": {
                "type": "string",
                "description": "The notification event, matching a NotiFly template event.",
            },
            "template_id": {
                "type": "string",
                "description": "Optional template UUID to render the notification from.",
            },
            "variables": {
                "type": "object",
                "description": "Variables rendered into the template placeholders.",
            },
            "recipients": {
                "type": "object",
                "description": 'Per-channel addresses, e.g. {"email": "a@example.com"}.',
            },
            "scheduled_at": {
                "type": "string",
                "description": "Optional ISO-8601 timestamp; when set, delivery is deferred.",
            },
            "idempotency_key": {
                "type": "string",
                "description": "Optional idempotency key; a replay returns the original send. "
                "Defaults to the FlowOS execution id.",
            },
            "correlation_id": {
                "type": "string",
                "description": "Optional correlation ID echoed back by NotiFly. Defaults to "
                "the FlowOS execution id.",
            },
            "api_key": {
                "type": "string",
                "description": "NotiFly application API key. Resolved from the "
                "'notifly.api_key' credential when one is injected.",
            },
            "base_url": {
                "type": "string",
                "description": "NotiFly base URL (defaults to $NOTIFLY_URL or "
                "http://127.0.0.1:8000).",
            },
        },
        # Every send carries an Idempotency-Key derived from
        # the node's correlation id, and NotiFly replays the original send
        # rather than delivering twice.
        effect=NodeEffect.IDEMPOTENT,
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        recipients = context.config.get("recipients")
        if not isinstance(recipients, Mapping) or not recipients:
            return NodeResult.failure("config key 'recipients' must be a non-empty object")
        if any(channel not in _ALLOWED_CHANNELS for channel in recipients):
            return NodeResult.failure(
                "config key 'recipients' keys must be one of email, slack, discord, teams, webhook"
            )
        if any(
            not isinstance(address, str) or not address.strip() for address in recipients.values()
        ):
            return NodeResult.failure("config key 'recipients' values must be non-empty strings")
        try:
            event = _string(context.config, "event")
            url = _base_url(context.config)
            api_key = _api_key(context.config, context.credentials)
            # The idempotency key must identify *this send*, not the run: a
            # workflow with two notifly.send nodes shares one execution id, so
            # keying on it alone would make NotiFly treat the second send as a
            # replay of the first and silently skip it. context.idempotency_key
            # is "<execution_id>:<node_id>" — unique per node, and stable
            # across retries of that node so a retry deduplicates correctly.
            idempotency_key = _optional_string(context.config, "idempotency_key")
            if idempotency_key is None:
                idempotency_key = context.idempotency_key
            correlation_id = _correlation_id(context)
            headers = _headers(
                api_key,
                idempotency_key=idempotency_key,
                correlation_id=correlation_id,
                trace_id=context.trace_id,
            )
            payload: dict[str, object] = {"event": event, "recipients": dict(recipients)}
            template_id = _optional_string(context.config, "template_id")
            if template_id is not None:
                payload["template_id"] = template_id
            variables = _optional_mapping(context.config, "variables")
            if variables is not None:
                payload["variables"] = dict(variables)
            scheduled_at = _optional_string(context.config, "scheduled_at")
            if scheduled_at is not None:
                payload["scheduled_at"] = scheduled_at
            data = await _call(
                base_url=url,
                path="/v1/notifications",
                method="POST",
                payload=payload,
                headers=headers,
                transport=self._transport,
            )
            if not isinstance(data, Mapping):
                return NodeResult.failure("notifly send returned an unexpected payload")
            notification, deliveries = _notification_outputs(data)
        except (ValueError, NotiFlyError) as exc:
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "notification": dict(notification),
                "deliveries": list(deliveries),
                "notification_id": notification.get("id"),
                "status": notification.get("status"),
                "correlation_id": notification.get("correlation_id"),
            }
        )


class PollNode(BaseNode):
    """Polls a NotiFly notification until it reaches a terminal status."""

    manifest = NodeManifest(
        node_type="notifly.poll",
        display_name="NotiFly Poll",
        description="Polls a NotiFly notification until it reaches a terminal status "
        "(sent, partial, failed, cancelled) or a timeout elapses.",
        category="notifly",
        icon="poll",
        version="1.0.0",
        output_keys=("notification", "deliveries", "notification_id", "status", "terminal"),
        required_credentials=(_CREDENTIAL_REQUIREMENT,),
        config_schema={
            "notification_id": {
                "type": "string",
                "description": "The notification UUID to poll.",
            },
            "poll_interval_seconds": {
                "type": "number",
                "description": "Seconds between polls (default 2).",
            },
            "max_wait_seconds": {
                "type": "number",
                "description": "Maximum seconds to keep polling (default 60).",
            },
            "correlation_id": {
                "type": "string",
                "description": "Optional correlation ID echoed back by NotiFly.",
            },
            "api_key": {
                "type": "string",
                "description": "NotiFly application API key. Resolved from the "
                "'notifly.api_key' credential when one is injected.",
            },
            "base_url": {
                "type": "string",
                "description": "NotiFly base URL (defaults to $NOTIFLY_URL or "
                "http://127.0.0.1:8000).",
            },
        },
        # Reads notification status; changes nothing.
        effect=NodeEffect.READ_ONLY,
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def _poll_once(
        self,
        client: httpx.AsyncClient,
        url: str,
        headers: Mapping[str, str],
        notification_id: str,
    ) -> tuple[Mapping[str, object], list[object]]:
        data = await _request(
            client,
            base_url=url,
            path=f"/v1/notifications/{notification_id}",
            headers=headers,
        )
        if not isinstance(data, Mapping):
            raise NotiFlyError("notifly poll returned an unexpected payload")
        return _notification_outputs(data)

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            notification_id = _string(context.config, "notification_id")
            url = _base_url(context.config)
            api_key = _api_key(context.config, context.credentials)
            headers = _headers(
                api_key,
                correlation_id=_correlation_id(context),
                trace_id=context.trace_id,
            )
            poll_interval = _positive_number(context.config, "poll_interval_seconds", 2.0)
            max_wait = _positive_number(context.config, "max_wait_seconds", 60.0)
            # One client for the whole poll loop: a client per iteration opens
            # (and tears down) a connection per poll, which measured ~35x
            # slower over a real socket for a 30-poll run. The client's
            # lifetime is exactly this run, so nothing is shared between
            # executions or event loops.
            async with _client(self._transport) as client:
                notification, deliveries = await self._poll_once(
                    client, url, headers, notification_id
                )
                terminal = notification.get("status") in TERMINAL_STATUSES
                deadline = time.monotonic() + max_wait
                while not terminal and time.monotonic() < deadline:
                    await asyncio.sleep(poll_interval)
                    notification, deliveries = await self._poll_once(
                        client, url, headers, notification_id
                    )
                    terminal = notification.get("status") in TERMINAL_STATUSES
        except (ValueError, NotiFlyError) as exc:
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "notification": dict(notification),
                "deliveries": list(deliveries),
                "notification_id": notification.get("id"),
                "status": notification.get("status"),
                "terminal": terminal,
            }
        )


class CancelNode(BaseNode):
    """Cancels a pending or scheduled NotiFly notification."""

    manifest = NodeManifest(
        node_type="notifly.cancel",
        display_name="NotiFly Cancel",
        description="Cancels a pending or scheduled NotiFly notification.",
        category="notifly",
        icon="cancel",
        version="1.0.0",
        output_keys=("notification", "deliveries", "notification_id", "status"),
        required_credentials=(_CREDENTIAL_REQUIREMENT,),
        config_schema={
            "notification_id": {
                "type": "string",
                "description": "The notification UUID to cancel.",
            },
            "correlation_id": {
                "type": "string",
                "description": "Optional correlation ID echoed back by NotiFly.",
            },
            "api_key": {
                "type": "string",
                "description": "NotiFly application API key. Resolved from the "
                "'notifly.api_key' credential when one is injected.",
            },
            "base_url": {
                "type": "string",
                "description": "NotiFly base URL (defaults to $NOTIFLY_URL or "
                "http://127.0.0.1:8000).",
            },
        },
        # Cancelling an already-cancelled notification is a
        # no-op on the NotiFly side.
        effect=NodeEffect.IDEMPOTENT,
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            notification_id = _string(context.config, "notification_id")
            url = _base_url(context.config)
            api_key = _api_key(context.config, context.credentials)
            headers = _headers(
                api_key,
                correlation_id=_correlation_id(context),
                trace_id=context.trace_id,
            )
            data = await _call(
                base_url=url,
                path=f"/v1/notifications/{notification_id}/cancel",
                method="POST",
                headers=headers,
                transport=self._transport,
            )
            if not isinstance(data, Mapping):
                return NodeResult.failure("notifly cancel returned an unexpected payload")
            notification, deliveries = _notification_outputs(data)
        except (ValueError, NotiFlyError) as exc:
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "notification": dict(notification),
                "deliveries": list(deliveries),
                "notification_id": notification.get("id"),
                "status": notification.get("status"),
            }
        )


class PreviewNode(BaseNode):
    """Renders a NotiFly template with sample variables."""

    manifest = NodeManifest(
        node_type="notifly.preview",
        display_name="NotiFly Preview",
        description="Renders a NotiFly template with the supplied variables, returning the "
        "per-channel subject and body.",
        category="notifly",
        icon="preview",
        version="1.0.0",
        output_keys=("channels",),
        required_credentials=(_CREDENTIAL_REQUIREMENT,),
        config_schema={
            "template_id": {
                "type": "string",
                "description": "The template UUID to render.",
            },
            "variables": {
                "type": "object",
                "description": "Variables rendered into the template placeholders.",
            },
            "correlation_id": {
                "type": "string",
                "description": "Optional correlation ID echoed back by NotiFly.",
            },
            "api_key": {
                "type": "string",
                "description": "NotiFly application API key. Resolved from the "
                "'notifly.api_key' credential when one is injected.",
            },
            "base_url": {
                "type": "string",
                "description": "NotiFly base URL (defaults to $NOTIFLY_URL or "
                "http://127.0.0.1:8000).",
            },
        },
        # Renders a template; changes nothing.
        effect=NodeEffect.READ_ONLY,
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            template_id = _string(context.config, "template_id")
            url = _base_url(context.config)
            api_key = _api_key(context.config, context.credentials)
            headers = _headers(
                api_key,
                correlation_id=_correlation_id(context),
                trace_id=context.trace_id,
            )
            variables = _optional_mapping(context.config, "variables") or {}
            data = await _call(
                base_url=url,
                path=f"/v1/templates/{template_id}/preview",
                method="POST",
                payload={"variables": dict(variables)},
                headers=headers,
                transport=self._transport,
            )
            if not isinstance(data, Mapping):
                return NodeResult.failure("notifly preview returned an unexpected payload")
            channels = data.get("channels")
            if not isinstance(channels, Mapping):
                return NodeResult.failure("notifly preview returned an unexpected payload")
        except (ValueError, NotiFlyError) as exc:
            return NodeResult.failure(str(exc))
        return NodeResult.success({"channels": dict(channels)})
