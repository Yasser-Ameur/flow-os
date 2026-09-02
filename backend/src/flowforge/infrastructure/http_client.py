"""Shared HTTP request/response plumbing for `core.http.request` and connectors.

Extracted from :mod:`flowforge.infrastructure.nodes.http_request` so the
declarative connector nodes (:mod:`flowforge.infrastructure.connectors`) can
reuse the same auth-header building, response parsing, and error mapping
instead of duplicating it. Behavior is unchanged for `core.http.request`.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from urllib.parse import urlsplit

import httpx

from flowforge.infrastructure.ssrf_guard import resolve_pinned_address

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

#: Bound on how much of a non-2xx response body is echoed in an error message.
ERROR_BODY_EXCERPT_LIMIT = 500


def auth_headers_for_credentials(
    credentials: Mapping[str, object], *, api_key_header: str
) -> dict[str, str]:
    """Build the authentication header from whichever credential resolved.

    Checks, in order, ``api_key``, ``bearer``, ``basic``,
    ``oauth2_client_credentials`` (which also covers a resolved
    ``oauth2_authorization_code`` credential, since both resolve to the same
    ``{access_token, token_type}`` shape). Absent any resolved credential, no
    header is added.
    """
    api_key = credentials.get("api_key")
    if isinstance(api_key, Mapping):
        value = api_key.get("value")
        if isinstance(value, str) and value:
            return {api_key_header: value}

    bearer = credentials.get("bearer")
    if isinstance(bearer, Mapping):
        value = bearer.get("value")
        if isinstance(value, str) and value:
            return {"Authorization": f"Bearer {value}"}

    basic = credentials.get("basic")
    if isinstance(basic, Mapping):
        username = basic.get("username")
        password = basic.get("password")
        if isinstance(username, str) and isinstance(password, str):
            token = base64.b64encode(f"{username}:{password}".encode()).decode("ascii")
            return {"Authorization": f"Basic {token}"}

    oauth2 = credentials.get("oauth2_client_credentials")
    if isinstance(oauth2, Mapping):
        access_token = oauth2.get("access_token")
        if isinstance(access_token, str) and access_token:
            raw_token_type = oauth2.get("token_type")
            token_type = (
                raw_token_type
                if isinstance(raw_token_type, str) and raw_token_type.strip()
                else "Bearer"
            )
            return {"Authorization": f"{token_type} {access_token}"}

    return {}


def filter_response_headers(headers: httpx.Headers) -> dict[str, str]:
    """Drop hop-by-hop/framing headers not meaningful to a node's output."""
    return {
        name: value for name, value in headers.items() if name.lower() not in _HEADER_NAMES_TO_DROP
    }


def parse_response_body(response: httpx.Response) -> object:
    """Parse a response body as JSON, falling back to plain text."""
    try:
        return json.loads(response.text)
    except (json.JSONDecodeError, ValueError):
        return response.text


def error_body_excerpt(response: httpx.Response, *, limit: int = ERROR_BODY_EXCERPT_LIMIT) -> str:
    """Return a bounded excerpt of a non-2xx response body for error messages.

    Never includes request headers or credentials — only the provider's own
    response text, truncated so a large body cannot balloon a failure message.
    """
    text = response.text
    if len(text) > limit:
        return text[:limit] + "...(truncated)"
    return text


class HostPinningTransport(httpx.AsyncBaseTransport):
    """Wraps a transport, pinning requests for one host to a pre-validated address.

    A DNS-rebinding attacker wins if the connection is made by re-resolving
    the hostname at connect time: the address
    :func:`~flowforge.infrastructure.ssrf_guard.resolve_pinned_address`
    validated is not necessarily the one a second lookup returns. This
    transport closes that gap by rewriting the outgoing request's URL to the
    already-validated address itself — the wrapped transport then has nothing
    left to resolve — while the ``Host`` header (set by httpx from the
    original URL before this transport ever sees the request) is left alone,
    and the original hostname is passed through as the ``sni_hostname``
    extension so TLS certificate verification still checks against the name,
    not the IP.

    Only requests whose host matches the pinned host are rewritten, so a
    redirect to a different host (not that any call site here follows
    redirects — see ``send_request``/``resolve_transport``) would reach the
    wrapped transport unpinned rather than silently reusing this pin.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport, *, host: str, pinned_ip: str) -> None:
        self._inner = inner
        self._host = host
        self._pinned_ip = pinned_ip

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if (request.url.host or "").rstrip(".").lower() == self._host:
            request.url = request.url.copy_with(host=self._pinned_ip)
            request.extensions = {**request.extensions, "sni_hostname": self._host}
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def _host_and_port(url: str) -> tuple[str, int]:
    parsed = urlsplit(url)
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("URL must include a host")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return host, port


async def resolve_transport(
    url: str,
    *,
    transport: httpx.AsyncBaseTransport | None,
    allow_private_address: bool = False,
) -> httpx.AsyncBaseTransport:
    """Return *transport* unchanged, or a transport pinned to a resolved address.

    *transport* is normally ``None`` in production and non-``None`` only in
    tests (a fake/mock transport injected in place of real networking); in
    that case resolution is skipped entirely and the given transport is used
    as-is — it never makes a real connection, so there is nothing to pin.
    When *transport* is ``None``, *url*'s host is resolved and validated via
    :func:`~flowforge.infrastructure.ssrf_guard.resolve_pinned_address` and
    the returned transport pins every request for that host to the validated
    address (see :class:`HostPinningTransport`).
    """
    if transport is not None:
        return transport
    host, port = _host_and_port(url)
    pinned_ip = await resolve_pinned_address(host, port, allow_private=allow_private_address)
    return HostPinningTransport(httpx.AsyncHTTPTransport(), host=host, pinned_ip=pinned_ip)


async def send_request(
    *,
    method: str,
    url: str,
    headers: Mapping[str, str] | None,
    content: str | None = None,
    json_body: object = None,
    params: Mapping[str, str | int | float | bool | None] | None = None,
    timeout_seconds: float,
    transport: httpx.AsyncBaseTransport | None,
    allow_private_address: bool = False,
) -> httpx.Response:
    """Perform an HTTP request, letting `httpx.HTTPError`/`ValueError` propagate.

    Callers map those to :class:`~flowforge_sdk.NodeResult` failures themselves
    (the exact wording differs slightly between `core.http.request` and the
    connector nodes). When *transport* is ``None`` (production), *url*'s host
    is resolved and pinned first — see :func:`resolve_transport`; a
    ``ValueError`` from that resolution propagates just like any other
    request-construction failure.
    """
    resolved_transport = await resolve_transport(
        url, transport=transport, allow_private_address=allow_private_address
    )
    async with httpx.AsyncClient(
        transport=resolved_transport, timeout=httpx.Timeout(timeout_seconds)
    ) as client:
        return await client.request(
            method,
            url,
            headers=dict(headers) if headers else None,
            content=content,
            json=json_body,
            params=httpx.QueryParams(params) if params else None,
        )
