"""Declarative connector nodes: n8n-style "data, not code" integrations.

A connector is a JSON file under ``flowforge/connectors/`` describing a base
URL, an auth scheme, and a set of named operations (HTTP method, path, request
templates, and an optional output extraction path). This module loads every
shipped connector at import time, validates each definition, and dynamically
builds one :class:`~flowforge_sdk.BaseNode` subclass per ``(connector,
operation)`` pair — the same way :mod:`flowforge.infrastructure.nodes` ships
hand-written core nodes, except the node's ``run`` body is generated from data
instead of written by hand.

See ``docs/connectors.md`` for the full JSON format and the registration
mechanism (an entry point per generated node type).
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx

from flowforge.infrastructure.http_client import (
    auth_headers_for_credentials,
    error_body_excerpt,
    parse_response_body,
    send_request,
)
from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge.infrastructure.nodes.template import render_template, resolve_variable_path
from flowforge.infrastructure.ssrf_guard import assert_safe_url
from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeEffect,
    NodeManifest,
    NodeResult,
)

_VALID_AUTH_TYPES = frozenset(
    {
        "api_key",
        "bearer",
        "basic",
        "oauth2_client_credentials",
        "oauth2_authorization_code",
        "none",
    }
)
_VALID_EFFECTS = frozenset({"unsafe", "read_only", "idempotent"})
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
#: Matches a string that is *exactly* one ``$path`` placeholder end to end.
_WHOLE_VARIABLE_RE = re.compile(r"^\$(?P<path>[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)$")

_CONNECTORS_DIR = Path(__file__).resolve().parent.parent / "connectors"
_DEFAULT_TIMEOUT = 10.0


class ConnectorDefinitionError(Exception):
    """Raised when a connector JSON file is malformed."""


# ---------------------------------------------------------------------------
# Loading and validation
# ---------------------------------------------------------------------------


def load_connector_file(path: Path) -> dict[str, Any]:
    """Load and validate one connector definition file.

    Raises:
        ConnectorDefinitionError: If the file is not valid JSON, or the
            definition is missing a required key, uses an unknown ``auth``
            type or operation ``effect``, an operation is missing
            ``method``/``path``/``config_schema``, or two operations share a
            name.
    """
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConnectorDefinitionError(f"{path}: cannot read file: {exc}") from exc
    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ConnectorDefinitionError(f"{path}: invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ConnectorDefinitionError(f"{path}: connector definition must be a JSON object")

    _require_str(data, "id", path)
    _require_str(data, "display_name", path)
    if "base_url" not in data or not isinstance(data["base_url"], str):
        raise ConnectorDefinitionError(f"{path}: 'base_url' must be a string")

    auth = data.get("auth")
    if not isinstance(auth, dict):
        raise ConnectorDefinitionError(f"{path}: 'auth' must be an object")
    auth_type = auth.get("type")
    if auth_type not in _VALID_AUTH_TYPES:
        raise ConnectorDefinitionError(
            f"{path}: auth.type {auth_type!r} is not one of {sorted(_VALID_AUTH_TYPES)}"
        )

    host_allowlist = data.get("host_allowlist")
    if host_allowlist is not None and (
        not isinstance(host_allowlist, list)
        or not all(isinstance(item, str) for item in host_allowlist)
    ):
        raise ConnectorDefinitionError(f"{path}: 'host_allowlist' must be a list of strings")

    operations = data.get("operations")
    if not isinstance(operations, dict) or not operations:
        raise ConnectorDefinitionError(f"{path}: 'operations' must be a non-empty object")

    seen_operation_ids: set[str] = set()
    for op_id, op in operations.items():
        if op_id in seen_operation_ids:
            raise ConnectorDefinitionError(f"{path}: duplicate operation id {op_id!r}")
        seen_operation_ids.add(op_id)
        if not _IDENTIFIER_RE.fullmatch(op_id):
            raise ConnectorDefinitionError(
                f"{path}: operation id {op_id!r} must be a valid identifier"
            )
        _validate_operation(op, op_id=op_id, path=path)

    return data


def _require_str(data: Mapping[str, Any], key: str, path: Path) -> None:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConnectorDefinitionError(f"{path}: {key!r} must be a non-empty string")


def _validate_operation(op: Any, *, op_id: str, path: Path) -> None:
    if not isinstance(op, dict):
        raise ConnectorDefinitionError(f"{path}: operation {op_id!r} must be an object")
    _require_str(op, "display_name", path)
    method = op.get("method")
    if not isinstance(method, str) or not method.strip():
        raise ConnectorDefinitionError(f"{path}: operation {op_id!r} missing 'method'")
    if "path" not in op or not isinstance(op["path"], str):
        raise ConnectorDefinitionError(f"{path}: operation {op_id!r} missing 'path'")
    if op.get("effect") not in _VALID_EFFECTS:
        raise ConnectorDefinitionError(
            f"{path}: operation {op_id!r} effect {op.get('effect')!r} "
            f"is not one of {sorted(_VALID_EFFECTS)}"
        )
    config_schema = op.get("config_schema")
    if not isinstance(config_schema, dict) or config_schema.get("type") != "object":
        raise ConnectorDefinitionError(
            f"{path}: operation {op_id!r} 'config_schema' must be an object schema "
            "with type 'object'"
        )
    properties = config_schema.get("properties", {})
    if not isinstance(properties, dict):
        raise ConnectorDefinitionError(
            f"{path}: operation {op_id!r} config_schema.properties must be an object"
        )
    for field_name, field_schema in properties.items():
        if (
            not isinstance(field_schema, dict)
            or "title" not in field_schema
            or "description" not in field_schema
        ):
            raise ConnectorDefinitionError(
                f"{path}: operation {op_id!r} config field {field_name!r} "
                "must have 'title' and 'description'"
            )
    request_raw = op.get("request", {})
    if request_raw is not None and not isinstance(request_raw, dict):
        raise ConnectorDefinitionError(f"{path}: operation {op_id!r} 'request' must be an object")
    request: dict[str, Any] = request_raw if isinstance(request_raw, dict) else {}
    for section in ("query", "json", "headers"):
        if section in request and not isinstance(request[section], dict):
            raise ConnectorDefinitionError(
                f"{path}: operation {op_id!r} request.{section} must be an object"
            )
    output = op.get("output")
    if output is not None and (
        not isinstance(output, dict) or ("path" in output and not isinstance(output["path"], str))
    ):
        raise ConnectorDefinitionError(
            f"{path}: operation {op_id!r} 'output' must be an object with a string 'path'"
        )


def load_connectors_from_dir(directory: Path) -> dict[str, dict[str, Any]]:
    """Load and validate every ``*.json`` connector definition in *directory*.

    Raises:
        ConnectorDefinitionError: If any file fails validation, or two files
            declare the same connector ``id``.
    """
    connectors: dict[str, dict[str, Any]] = {}
    for file_path in sorted(directory.glob("*.json")):
        definition = load_connector_file(file_path)
        connector_id = definition["id"]
        if connector_id in connectors:
            raise ConnectorDefinitionError(f"{file_path}: duplicate connector id {connector_id!r}")
        connectors[connector_id] = definition
    return connectors


# ---------------------------------------------------------------------------
# Templating
# ---------------------------------------------------------------------------


def render_connector_value(value: object, scope: Mapping[str, object]) -> object:
    """Render a connector template value, preserving type for whole-placeholder strings.

    A string that is *exactly* one ``$path`` placeholder (the whole match, and
    nothing else) resolves to the native value at that path — so
    ``"$config.amount"`` yields a number when ``config.amount`` is a number,
    rather than being stringified. Any other string falls back to
    :func:`~flowforge.infrastructure.nodes.template.render_template`'s
    interpolation (which stringifies embedded values). Dicts and lists are
    rendered recursively; every other type passes through unchanged.

    Raises:
        ValueError: If a referenced variable is not found in *scope*.
    """
    if isinstance(value, str):
        whole = _WHOLE_VARIABLE_RE.fullmatch(value)
        if whole is not None:
            return resolve_variable_path(whole.group("path"), scope)
        return render_template(value, scope)
    if isinstance(value, dict):
        return {key: render_connector_value(item, scope) for key, item in value.items()}
    if isinstance(value, list):
        return [render_connector_value(item, scope) for item in value]
    return value


def _render_object(spec: Mapping[str, object], scope: Mapping[str, object]) -> dict[str, object]:
    """Render each entry of *spec*, silently omitting keys with unresolved variables.

    Connector ``query``/``json``/``headers`` templates commonly reference
    optional config fields (for example Slack's ``conversations_list``
    ``limit``/``cursor``). Rather than requiring every optional field to be
    filled in, a key whose value cannot be resolved is simply left out of the
    outgoing request instead of failing the whole operation. Path templates
    are rendered separately and are *not* forgiving this way, since a missing
    path segment (an owner/repo/etc.) means the operation cannot be routed at
    all.
    """
    rendered: dict[str, object] = {}
    for key, item in spec.items():
        try:
            rendered[key] = render_connector_value(item, scope)
        except ValueError:
            continue
    return rendered


def _build_scope(
    config: Mapping[str, object],
    inputs: Mapping[str, object],
    workflow_inputs: Mapping[str, object],
    credential_payload: Mapping[str, object] | None,
) -> dict[str, object]:
    merged = merge_inputs(inputs, workflow_inputs)
    scope: dict[str, object] = {**merged, **config}
    scope["config"] = dict(config)
    if credential_payload is not None:
        scope["credential"] = dict(credential_payload)
    return scope


# ---------------------------------------------------------------------------
# Output extraction
# ---------------------------------------------------------------------------


def _extract_pointer(body: object, pointer: str) -> object:
    """Walk a simple ``/a/b/0`` pointer through *body*; ``None`` if not found."""
    current = body
    for part in (segment for segment in pointer.split("/") if segment != ""):
        if isinstance(current, Mapping) and part in current:
            current = current[part]
        elif isinstance(current, list):
            try:
                index = int(part)
            except ValueError:
                return None
            if not (0 <= index < len(current)):
                return None
            current = current[index]
        else:
            return None
    return current


# ---------------------------------------------------------------------------
# Host allowlist (Discord: SSRF guard alone permits any public host)
# ---------------------------------------------------------------------------


def _check_host_allowlist(url: str, host_allowlist: Sequence[str] | None) -> None:
    if not host_allowlist:
        return
    from urllib.parse import urlparse

    host = (urlparse(url).hostname or "").rstrip(".").lower()
    for allowed in host_allowlist:
        allowed_host = allowed.strip().rstrip(".").lower()
        if host == allowed_host or host.endswith(f".{allowed_host}"):
            return
    raise ValueError(f"host {host!r} is not in the allowed host list {list(host_allowlist)}")


# ---------------------------------------------------------------------------
# Node class generation
# ---------------------------------------------------------------------------


def _credential_type_bucket(auth_type: str) -> str:
    """Map an auth type to the bucket key `auth_headers_for_credentials` expects."""
    if auth_type in ("oauth2_client_credentials", "oauth2_authorization_code"):
        return "oauth2_client_credentials"
    return auth_type


def _build_config_schema(
    op_config_schema: Mapping[str, object], *, needs_credential: bool
) -> dict[str, object]:
    schema: dict[str, object] = json.loads(json.dumps(op_config_schema))
    if needs_credential:
        properties = schema.setdefault("properties", {})
        assert isinstance(properties, dict)
        properties["credential"] = {
            "type": ["string", "object"],
            "description": "Stored credential for this connector.",
        }
    return schema


_RunFn = Callable[[BaseNode, NodeContext], Awaitable[NodeResult]]


def _make_run(
    *,
    connector_id: str,
    connector: Mapping[str, object],
    op_id: str,
    op: Mapping[str, object],
    node_type: str,
    auth_type: str,
    api_key_header: str,
    host_allowlist: Sequence[str] | None,
    output_path: str | None,
) -> _RunFn:
    base_url = str(connector["base_url"])
    method = str(op["method"]).upper()
    path_template = str(op["path"])
    request_spec_raw = op.get("request") or {}
    assert isinstance(request_spec_raw, Mapping)
    query_spec = request_spec_raw.get("query") or {}
    json_spec = request_spec_raw.get("json") or {}
    headers_spec = request_spec_raw.get("headers") or {}
    assert isinstance(query_spec, Mapping)
    assert isinstance(json_spec, Mapping)
    assert isinstance(headers_spec, Mapping)

    async def run(self: BaseNode, context: NodeContext) -> NodeResult:
        credential_payload: Mapping[str, object] | None = None
        if auth_type != "none":
            resolved = context.credentials.get("credential")
            if not isinstance(resolved, Mapping):
                return NodeResult.failure(
                    f"{node_type}: required credential 'credential' (type={auth_type!r}) "
                    "is not available"
                )
            credential_payload = resolved

        scope = _build_scope(
            context.config, context.inputs, context.workflow_inputs, credential_payload
        )

        try:
            if base_url == "":
                webhook_url = context.config.get("webhook_url")
                if not isinstance(webhook_url, str) or not webhook_url.strip():
                    raise ValueError("config key 'webhook_url' must be a non-empty string")
                rendered_path = render_template(path_template, scope) if path_template else ""
                url = webhook_url.strip().rstrip("/") + rendered_path
            else:
                rendered_path = render_template(path_template, scope)
                url = base_url.rstrip("/") + rendered_path

            assert_safe_url(url)
            _check_host_allowlist(url, host_allowlist)

            query: dict[str, str | int | float | bool | None] = {
                key: value
                for key, value in _render_object(query_spec, scope).items()
                if isinstance(value, (str, int, float, bool)) or value is None
            }
            json_body = _render_object(json_spec, scope) if json_spec else None
            headers = {
                str(key): str(value) for key, value in _render_object(headers_spec, scope).items()
            }
            if auth_type != "none":
                assert credential_payload is not None
                headers.update(
                    auth_headers_for_credentials(
                        {_credential_type_bucket(auth_type): credential_payload},
                        api_key_header=api_key_header,
                    )
                )
        except ValueError as exc:
            return NodeResult.failure(f"{node_type}: invalid request: {exc}")

        try:
            response = await send_request(
                method=method,
                url=url,
                headers=headers,
                json_body=json_body,
                params=query or None,
                timeout_seconds=_DEFAULT_TIMEOUT,
                transport=self._transport,  # type: ignore[attr-defined]
                # `_check_host_allowlist` above already refused any host not
                # on the connector's own allowlist, so a host that reached
                # here is either allowlist-exempt from the private-range
                # refusal (Discord-style deployments pointing at an internal
                # gateway) or there is no allowlist at all, in which case this
                # is a no-op.
                allow_private_address=bool(host_allowlist),
            )
        except (httpx.HTTPError, ValueError) as exc:
            return NodeResult.failure(f"{node_type}: request failed: {exc}")

        if not (200 <= response.status_code < 300):
            excerpt = error_body_excerpt(response)
            return NodeResult.failure(
                f"{node_type}: request failed with status {response.status_code}: {excerpt}"
            )

        body = parse_response_body(response)
        outputs: dict[str, object] = {"body": body}
        if output_path is not None:
            outputs["result"] = _extract_pointer(body, output_path)
        return NodeResult.success(outputs)

    return run


def _make_node_class(
    connector: Mapping[str, object], op_id: str, op: Mapping[str, object]
) -> type[BaseNode]:
    connector_id = str(connector["id"])
    node_type = f"{connector_id}.{op_id}"
    auth = connector["auth"]
    assert isinstance(auth, Mapping)
    auth_type = str(auth["type"])
    api_key_header = str(auth.get("header") or "X-API-Key")
    host_allowlist_raw = connector.get("host_allowlist")
    host_allowlist = list(host_allowlist_raw) if isinstance(host_allowlist_raw, list) else None

    needs_credential = auth_type != "none"
    config_schema = _build_config_schema(op["config_schema"], needs_credential=needs_credential)  # type: ignore[arg-type]
    required_credentials: tuple[CredentialRequirementSpec, ...] = ()
    if needs_credential:
        required_credentials = (
            CredentialRequirementSpec(
                name="credential",
                credential_type=auth_type,
                purpose=f"Credential used to authenticate {connector['display_name']} requests.",
                optional=False,
            ),
        )

    output = op.get("output") or {}
    output_path = output.get("path") if isinstance(output, Mapping) else None
    output_keys = ("body", "result") if output_path is not None else ("body",)

    manifest = NodeManifest(
        node_type=node_type,
        display_name=f"{connector['display_name']}: {op['display_name']}",
        description=str(op.get("description", "")),
        category=str(connector["display_name"]),
        icon="",
        version="1.0.0",
        output_keys=output_keys,
        config_schema=config_schema,
        required_credentials=required_credentials,
        effect=NodeEffect(str(op["effect"])),
    )

    run = _make_run(
        connector_id=connector_id,
        connector=connector,
        op_id=op_id,
        op=op,
        node_type=node_type,
        auth_type=auth_type,
        api_key_header=api_key_header,
        host_allowlist=host_allowlist,
        output_path=output_path,
    )

    def init(self: BaseNode, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport  # type: ignore[attr-defined]

    class_name = _class_name(connector_id, op_id)
    return type(
        class_name,
        (BaseNode,),
        {"manifest": manifest, "__init__": init, "run": run},
    )


def _class_name(connector_id: str, op_id: str) -> str:
    return f"{connector_id[:1].upper()}{connector_id[1:]}_{op_id}"


def build_node_classes(connectors: Mapping[str, dict[str, Any]]) -> dict[str, type[BaseNode]]:
    """Build one node class per ``(connector, operation)`` pair.

    Returns a mapping of ``node_type`` (e.g. ``"slack.send_message"``) to the
    generated :class:`~flowforge_sdk.BaseNode` subclass.
    """
    classes: dict[str, type[BaseNode]] = {}
    for connector in connectors.values():
        operations = connector["operations"]
        for op_id, op in operations.items():
            node_cls = _make_node_class(connector, op_id, op)
            classes[node_cls.manifest.node_type] = node_cls
    return classes


def list_connector_node_classes() -> dict[str, type[BaseNode]]:
    """Return every generated connector node class, keyed by ``node_type``."""
    return dict(_GENERATED_NODE_CLASSES)


# ---------------------------------------------------------------------------
# Module-level discovery: load the shipped connectors and expose their node
# classes as module attributes, so each can be referenced individually from a
# `pyproject.toml` entry point (e.g. "flowforge.infrastructure.connectors:Slack_send_message").
# ---------------------------------------------------------------------------

_SHIPPED_CONNECTORS = load_connectors_from_dir(_CONNECTORS_DIR)
_GENERATED_NODE_CLASSES = build_node_classes(_SHIPPED_CONNECTORS)

_module = sys.modules[__name__]
for _connector in _SHIPPED_CONNECTORS.values():
    for _op_id in _connector["operations"]:
        _cls = _GENERATED_NODE_CLASSES[f"{_connector['id']}.{_op_id}"]
        setattr(_module, _cls.__name__, _cls)
del _module, _connector, _op_id, _cls
