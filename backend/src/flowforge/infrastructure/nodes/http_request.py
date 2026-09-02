"""The ``core.http.request`` node: performs an outbound HTTP request.

The request is fully described by the node configuration (method, url,
headers, body, timeout). Configuration strings are interpolated by the engine
before the node runs, so URLs and headers may reference run data via
``{{ workflow.key }}`` placeholders.

The node refuses to target loopback, link-local, private, reserved, or
multicast addresses as a lightweight SSRF guard.

A ``config["credential"]`` reference (see
:mod:`flowforge.application.credentials`) authenticates the request. The node
declares one optional requirement per supported credential type
(``api_key``, ``bearer``, ``basic``, ``oauth2_client_credentials``); the
stored credential's own type determines which requirement actually resolves,
so a single ``credential`` reference is enough regardless of which kind of
credential it names. Whichever one resolves builds the request's
``Authorization`` (or, for ``api_key``, a configurable header). A node with no
``credential`` configured behaves exactly as before.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass

import httpx

from flowforge.infrastructure.ssrf_guard import assert_safe_url
from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeEffect,
    NodeManifest,
    NodeResult,
)

_DEFAULT_TIMEOUT = 10.0
_DEFAULT_API_KEY_HEADER = "X-API-Key"
#: RFC 7230 `token` characters, the legal alphabet for a header field-name.
_HEADER_TOKEN_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
#: Header names an interpolated ``api_key_header`` must never claim: doing so
#: would let workflow-controlled config re-route the request behind the
#: SSRF-checked address (``Host``) or forge auth/framing the transport relies
#: on.
_FORBIDDEN_API_KEY_HEADERS = frozenset(
    {"host", "content-length", "transfer-encoding", "connection", "authorization"}
)
_CREDENTIAL_REQUIREMENTS = (
    CredentialRequirementSpec(
        name="api_key",
        credential_type="api_key",
        purpose="API key sent as a request header",
        scopes=("value",),
        optional=True,
    ),
    CredentialRequirementSpec(
        name="bearer",
        credential_type="bearer",
        purpose="Bearer token sent as the Authorization header",
        scopes=("value",),
        optional=True,
    ),
    CredentialRequirementSpec(
        name="basic",
        credential_type="basic",
        purpose="Username and password sent as HTTP Basic auth",
        scopes=("username", "password"),
        optional=True,
    ),
    CredentialRequirementSpec(
        name="oauth2_client_credentials",
        credential_type="oauth2_client_credentials",
        purpose="OAuth2 access token sent as the Authorization header",
        optional=True,
    ),
)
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
            "credential": {
                "type": ["string", "object"],
                "description": "Stored credential (api_key, bearer, basic, or "
                "oauth2_client_credentials) used to authenticate the request.",
            },
            "api_key_header": {
                "type": "string",
                "description": "Header name for an api_key credential (default X-API-Key).",
            },
        },
        required_credentials=_CREDENTIAL_REQUIREMENTS,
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
            request = self._request_from_config(context.config, context.credentials)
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

    def _request_from_config(
        self, config: Mapping[str, object], credentials: Mapping[str, object]
    ) -> _RequestSpec:
        url = str(config["url"]).strip()
        assert_safe_url(url)

        raw_method = config.get("method", "GET")
        method = str(raw_method).upper() if isinstance(raw_method, str) else "GET"

        raw_headers = config.get("headers", {})
        headers: dict[str, str] = {}
        if isinstance(raw_headers, Mapping):
            headers = {str(key): _header_value(value) for key, value in raw_headers.items()}
        api_key_header = _validated_api_key_header(config)
        headers.update(_auth_headers(config, credentials, api_key_header=api_key_header))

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


def _validated_api_key_header(config: Mapping[str, object]) -> str:
    """Validate and return the header name an api_key credential is sent under.

    Runs unconditionally, whether or not an api_key credential actually
    resolves, so a bad value fails the same way any other bad configuration
    does. Restricting to RFC 7230 token characters keeps the value a single
    header name (no folding, no CRLF injection); the additional denylist stops
    an interpolated value from re-routing the request's virtual host
    (``Host``), forging the framing the transport relies on
    (``Content-Length``/``Transfer-Encoding``/``Connection``), or overriding a
    different auth scheme (``Authorization``) — none of which "the header this
    API key goes in" should ever mean.
    """
    raw = config.get("api_key_header", _DEFAULT_API_KEY_HEADER)
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("config key 'api_key_header' must be a non-empty string")
    name = raw.strip()
    if not _HEADER_TOKEN_RE.fullmatch(name):
        raise ValueError(f"config key 'api_key_header' is not a valid header name: {name!r}")
    if name.lower() in _FORBIDDEN_API_KEY_HEADERS:
        raise ValueError(f"config key 'api_key_header' must not be {name!r}")
    return name


def _auth_headers(
    config: Mapping[str, object], credentials: Mapping[str, object], *, api_key_header: str
) -> dict[str, str]:
    """Build the authentication header from whichever credential resolved.

    At most one of the node's optional requirements resolves for a given
    ``config["credential"]`` reference, because the stored credential's own
    type gates which requirement's ``credential_type`` matches (see
    :mod:`flowforge.application.credentials`). Absent any resolved credential,
    no header is added and behaviour is unchanged.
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
