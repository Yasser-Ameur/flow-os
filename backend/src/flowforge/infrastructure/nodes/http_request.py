"""The ``core.http.request`` node: performs an outbound HTTP request.

The request is fully described by the node configuration (method, url,
headers, body, timeout). Configuration strings are interpolated by the engine
before the node runs, so URLs and headers may reference run data via
``{{ workflow.key }}`` placeholders.

The node refuses to target loopback, link-local, private, reserved, or
multicast addresses as a lightweight SSRF guard.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from ipaddress import ip_address
from urllib.parse import urlparse

import httpx

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_DEFAULT_TIMEOUT = 10.0
_HEADER_NAMES_TO_DROP = frozenset(
    {
        "transfer-encoding",
        "content-length",
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "upgrade",
    }
)


@dataclass(frozen=True, slots=True)
class _RequestSpec:
    """Validated request parameters extracted from node configuration."""

    method: str
    headers: dict[str, str]
    content: str | None
    json_body: object
    timeout: float


class HttpRequestNode(BaseNode):
    """Performs the configured HTTP request and reports its outcome.

    Args:
        transport: Optional :class:`httpx` transport to use instead of the
            default networking transport. Intended for tests.
    """

    manifest = NodeManifest(
        node_type="core.http.request",
        display_name="HTTP Request",
        description="Performs an HTTP request and exposes the response.",
        category="core",
        icon="http",
        version="1.0.0",
        output_keys=("status", "headers", "body"),
        config_schema={
            "method": {
                "type": "string",
                "description": "HTTP method (defaults to GET).",
            },
            "url": {"type": "string", "description": "The request URL."},
            "headers": {
                "type": "object",
                "description": "Additional request headers.",
            },
            "body": {
                "type": ["object", "string"],
                "description": "Request body; objects are sent as JSON.",
            },
            "timeout": {
                "type": "number",
                "description": "Request timeout in seconds (default 10).",
            },
        },
        # A generic HTTP call cannot know its own method at
        # registration time. A POST that times out may well have been applied,
        # so the safe default holds; a workflow author who knows a particular
        # use is a read sets `effect` on the node instead.
        effect=NodeEffect.UNSAFE,
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        url = context.config.get("url")
        if not isinstance(url, str) or not url.strip():
            return NodeResult.failure("config key 'url' must be a non-empty string")
        try:
            request = self._request_from_config(context.config)
        except ValueError as exc:
            return NodeResult.failure(str(exc))

        try:
            async with httpx.AsyncClient(
                transport=self._transport, timeout=httpx.Timeout(request.timeout)
            ) as client:
                response = await client.request(
                    request.method,
                    url,
                    headers=request.headers or None,
                    content=request.content,
                    json=request.json_body,
                )
        except (httpx.HTTPError, ValueError) as exc:
            return NodeResult.failure(f"http request failed: {exc}")

        return NodeResult.success(
            {
                "status": response.status_code,
                "headers": {
                    name: value
                    for name, value in response.headers.items()
                    if name.lower() not in _HEADER_NAMES_TO_DROP
                },
                "body": _parse_body(response),
            }
        )

    def _request_from_config(self, config: Mapping[str, object]) -> _RequestSpec:
        url = str(config["url"]).strip()
        _assert_safe_url(url)

        raw_method = config.get("method", "GET")
        method = str(raw_method).upper() if isinstance(raw_method, str) else "GET"

        raw_headers = config.get("headers", {})
        headers: dict[str, str] = {}
        if isinstance(raw_headers, Mapping):
            headers = {str(key): _header_value(value) for key, value in raw_headers.items()}

        raw_body = config.get("body")
        content: str | None = None
        json_body: object = None
        if isinstance(raw_body, Mapping):
            json_body = dict(raw_body)
        elif raw_body is not None:
            content = str(raw_body)

        raw_timeout = config.get("timeout", _DEFAULT_TIMEOUT)
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)):
            raise ValueError("config key 'timeout' must be a number")
        timeout = float(max(0, raw_timeout))

        return _RequestSpec(
            method=method,
            headers=headers,
            content=content,
            json_body=json_body,
            timeout=timeout,
        )


def _header_value(value: object) -> str:
    if isinstance(value, (str, int, float)) and not isinstance(value, bool):
        return str(value)
    if value is None:
        return ""
    raise ValueError(f"invalid header value: {value!r}")


def _parse_body(response: httpx.Response) -> object:
    try:
        return json.loads(response.text)
    except (json.JSONDecodeError, ValueError):
        return response.text


def _assert_safe_url(url: str) -> None:
    """Reject URLs that could target non-public network ranges (SSRF guard)."""
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("URL must include a host")
    if host == "localhost" or host.endswith(".localhost"):
        raise ValueError("loopback hostnames are not allowed")
    try:
        address = ip_address(host)
    except ValueError:
        return
    if (
        address.is_loopback
        or address.is_link_local
        or address.is_private
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
    ):
        raise ValueError(f"non-public address not allowed: {host}")
