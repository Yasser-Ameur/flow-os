"""Tests for the declarative connector loader and generated node classes."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from uuid import uuid4

import httpx
import pytest

from flowforge.infrastructure import connectors as connectors_module
from flowforge.infrastructure.connectors import (
    ConnectorDefinitionError,
    list_connector_node_classes,
    load_connector_file,
    load_connectors_from_dir,
)
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge_sdk import NodeContext

if TYPE_CHECKING:
    from pathlib import Path

_EXPECTED_NODE_TYPES = {
    "slack.send_message",
    "slack.conversations_list",
    "discord.execute_webhook",
    "telegram.send_message",
    "github.create_issue",
    "github.create_issue_comment",
    "github.get_repository",
    "gitlab.create_issue",
    "sendgrid.mail_send",
    "stripe.retrieve_customer",
    "stripe.create_customer",
}


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        **kwargs,
    )


def _transport(handler: object) -> httpx.AsyncBaseTransport:
    return httpx.MockTransport(handler)  # type: ignore[arg-type]


# --- loading / validation ----------------------------------------------------


def test_shipped_connectors_load_without_error() -> None:
    classes = list_connector_node_classes()
    assert set(classes) == _EXPECTED_NODE_TYPES


def _write(tmp_path: Path, name: str, data: dict) -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _valid_definition() -> dict:
    return {
        "id": "acme",
        "display_name": "Acme",
        "base_url": "https://acme.example.com",
        "auth": {"type": "bearer"},
        "operations": {
            "ping": {
                "display_name": "Ping",
                "method": "GET",
                "path": "/ping",
                "effect": "read_only",
                "config_schema": {"type": "object", "properties": {}},
            }
        },
    }


def test_bad_connector_missing_key_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    del data["display_name"]
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="display_name"):
        load_connector_file(path)


def test_bad_connector_invalid_auth_type_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["auth"] = {"type": "carrier_pigeon"}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match=r"auth\.type"):
        load_connector_file(path)


def test_bad_connector_invalid_effect_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["effect"] = "pure"
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="effect"):
        load_connector_file(path)


def test_bad_connector_duplicate_operation_ids_fails_to_load(tmp_path: Path) -> None:
    # JSON objects cannot have duplicate keys once parsed, so simulate the
    # duplicate check by loading a directory containing the same connector id
    # from two files instead.
    data = _valid_definition()
    _write(tmp_path, "acme1.json", data)
    _write(tmp_path, "acme2.json", data)
    with pytest.raises(ConnectorDefinitionError, match="duplicate connector id"):
        load_connectors_from_dir(tmp_path)


def test_bad_connector_missing_method_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    del data["operations"]["ping"]["method"]
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="method"):
        load_connector_file(path)


def test_good_directory_loads_cleanly(tmp_path: Path) -> None:
    _write(tmp_path, "acme.json", _valid_definition())
    loaded = load_connectors_from_dir(tmp_path)
    assert set(loaded) == {"acme"}


def test_unreadable_connector_file_fails_to_load(tmp_path: Path) -> None:
    with pytest.raises(ConnectorDefinitionError, match="cannot read file"):
        load_connector_file(tmp_path)  # a directory, not a file: read_text raises OSError


def test_invalid_json_fails_to_load(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(ConnectorDefinitionError, match="invalid JSON"):
        load_connector_file(path)


def test_non_object_json_fails_to_load(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(ConnectorDefinitionError, match="must be a JSON object"):
        load_connector_file(path)


def test_missing_base_url_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    del data["base_url"]
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="base_url"):
        load_connector_file(path)


def test_auth_not_object_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["auth"] = "bearer"
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="'auth' must be an object"):
        load_connector_file(path)


def test_invalid_host_allowlist_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["host_allowlist"] = ["ok", 5]
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="host_allowlist"):
        load_connector_file(path)


def test_empty_operations_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"] = {}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="'operations' must be a non-empty object"):
        load_connector_file(path)


def test_invalid_operation_id_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["1bad"] = data["operations"].pop("ping")
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="must be a valid identifier"):
        load_connector_file(path)


def test_operation_not_object_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"] = "not-a-dict"
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="must be an object"):
        load_connector_file(path)


def test_missing_path_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    del data["operations"]["ping"]["path"]
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="missing 'path'"):
        load_connector_file(path)


def test_config_schema_not_object_type_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["config_schema"] = {"type": "array"}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="config_schema"):
        load_connector_file(path)


def test_config_schema_properties_not_object_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["config_schema"] = {"type": "object", "properties": "nope"}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match=r"config_schema\.properties"):
        load_connector_file(path)


def test_config_field_missing_title_or_description_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["config_schema"] = {
        "type": "object",
        "properties": {"foo": {"type": "string"}},
    }
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="must have 'title' and 'description'"):
        load_connector_file(path)


def test_request_not_object_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["request"] = "nope"
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="'request' must be an object"):
        load_connector_file(path)


def test_request_section_not_object_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["request"] = {"query": "nope"}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match=r"request\.query must be an object"):
        load_connector_file(path)


def test_output_invalid_fails_to_load(tmp_path: Path) -> None:
    data = _valid_definition()
    data["operations"]["ping"]["output"] = {"path": 5}
    path = _write(tmp_path, "bad.json", data)
    with pytest.raises(ConnectorDefinitionError, match="'output' must be an object"):
        load_connector_file(path)


# --- templating / extraction helpers ----------------------------------------


def test_render_connector_value_recurses_dicts_and_lists() -> None:
    scope = {"config": {"x": 5, "y": "hi"}}
    rendered = connectors_module.render_connector_value(
        {"a": "$config.x", "b": ["$config.y", "literal", 7]}, scope
    )
    assert rendered == {"a": 5, "b": ["hi", "literal", 7]}


def test_extract_pointer_returns_indexed_list_item() -> None:
    assert connectors_module._extract_pointer({"a": [1, 2, 3]}, "a/1") == 2


def test_extract_pointer_returns_none_for_non_integer_index() -> None:
    assert connectors_module._extract_pointer({"a": [1, 2, 3]}, "a/x") is None


def test_extract_pointer_returns_none_for_out_of_range_index() -> None:
    assert connectors_module._extract_pointer({"a": [1, 2, 3]}, "a/9") is None


def test_extract_pointer_returns_none_for_non_container() -> None:
    assert connectors_module._extract_pointer("scalar", "a") is None


def test_credential_type_bucket_maps_oauth2_authorization_code() -> None:
    assert (
        connectors_module._credential_type_bucket("oauth2_authorization_code")
        == "oauth2_client_credentials"
    )


# --- registry parity -----------------------------------------------------


def test_registry_exposes_connector_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    classes = list_connector_node_classes()
    assert classes["slack.conversations_list"].manifest.effect.value == "read_only"
    assert classes["slack.send_message"].manifest.effect.value == "unsafe"
    assert classes["github.get_repository"].manifest.effect.value == "read_only"


def test_entry_point_registry_discovers_connector_nodes() -> None:
    registry = EntryPointNodeRegistry()
    assert "slack.send_message" in registry
    assert "github.create_issue" in registry
    runner = registry.get("slack.send_message")
    assert runner.manifest.node_type == "slack.send_message"


# --- execution -------------------------------------------------------------


async def test_slack_send_message_renders_request() -> None:
    node = connectors_module.Slack_send_message(
        transport=_transport(lambda request: _assert_slack_request(request))
    )
    result = await node.run(
        _context(
            config={"channel": "C123", "text": "hello"},
            credentials={"credential": {"value": "xoxb-tok"}},
        )
    )
    assert result.succeeded
    assert result.outputs["body"] == {"ok": True}
    assert result.outputs["result"] is True


def _assert_slack_request(request: httpx.Request) -> httpx.Response:
    assert request.url == "https://slack.com/api/chat.postMessage"
    assert request.headers.get("authorization") == "Bearer xoxb-tok"
    body = json.loads(request.content)
    assert body == {"channel": "C123", "text": "hello"}
    return httpx.Response(200, json={"ok": True})


async def test_github_create_issue_renders_path_and_body() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://api.github.com/repos/acme/widgets/issues"
        assert request.headers.get("authorization") == "Bearer gh-tok"
        body = json.loads(request.content)
        assert body == {"title": "Bug", "body": "It broke"}
        return httpx.Response(201, json={"number": 7})

    node = connectors_module.Github_create_issue(transport=_transport(handler))
    result = await node.run(
        _context(
            config={"owner": "acme", "repo": "widgets", "title": "Bug", "body": "It broke"},
            credentials={"credential": {"value": "gh-tok"}},
        )
    )
    assert result.succeeded
    assert result.outputs["result"] == 7


async def test_telegram_send_message_embeds_bot_token_in_path() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://api.telegram.org/bot12345:secret/sendMessage"
        body = json.loads(request.content)
        assert body == {"chat_id": "42", "text": "hi"}
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 99}})

    node = connectors_module.Telegram_send_message(transport=_transport(handler))
    result = await node.run(
        _context(
            config={"chat_id": "42", "text": "hi"},
            credentials={"credential": {"value": "12345:secret"}},
        )
    )
    assert result.succeeded
    assert result.outputs["result"] == 99


async def test_ssrf_guard_rejects_private_webhook_url() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200)

    node = connectors_module.Discord_execute_webhook(transport=_transport(handler))
    result = await node.run(
        _context(config={"webhook_url": "http://127.0.0.1/webhooks/1/tok", "content": "hi"})
    )
    assert not result.succeeded
    assert not called


async def test_discord_host_allowlist_rejects_non_discord_host() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200)

    node = connectors_module.Discord_execute_webhook(transport=_transport(handler))
    result = await node.run(
        _context(config={"webhook_url": "https://evil.example.com/webhooks/1/tok", "content": "hi"})
    )
    assert not result.succeeded
    assert not called


async def test_discord_execute_webhook_allows_discord_host() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://discord.com/webhooks/1/tok"
        return httpx.Response(204)

    node = connectors_module.Discord_execute_webhook(transport=_transport(handler))
    result = await node.run(
        _context(config={"webhook_url": "https://discord.com/webhooks/1/tok", "content": "hi"})
    )
    assert result.succeeded


async def test_missing_credential_fails_closed_without_request() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200)

    node = connectors_module.Slack_send_message(transport=_transport(handler))
    result = await node.run(_context(config={"channel": "C1", "text": "hi"}, credentials={}))
    assert not result.succeeded
    assert not called


async def test_api_error_maps_to_failure_with_status_and_bounded_excerpt_no_secrets() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("authorization") == "Bearer gh-tok"
        return httpx.Response(404, json={"message": "Not Found"})

    node = connectors_module.Github_get_repository(transport=_transport(handler))
    result = await node.run(
        _context(
            config={"owner": "acme", "repo": "missing"},
            credentials={"credential": {"value": "gh-tok"}},
        )
    )
    assert not result.succeeded
    error = result.error or ""
    assert "404" in error
    assert "Not Found" in error
    assert "gh-tok" not in error
    assert "authorization" not in error.lower()


async def test_discord_webhook_missing_url_fails_without_request() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200)

    node = connectors_module.Discord_execute_webhook(transport=_transport(handler))
    result = await node.run(_context(config={"content": "hi"}))
    assert not result.succeeded
    assert "webhook_url" in (result.error or "")
    assert not called


async def test_request_transport_error_maps_to_failure() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    node = connectors_module.Slack_send_message(transport=_transport(handler))
    result = await node.run(
        _context(
            config={"channel": "C1", "text": "hi"},
            credentials={"credential": {"value": "xoxb-tok"}},
        )
    )
    assert not result.succeeded
    assert "request failed" in (result.error or "")


async def test_slack_conversations_list_is_read_only_get() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert str(request.url) == "https://slack.com/api/conversations.list?limit=5"
        return httpx.Response(200, json={"ok": True, "channels": ["a", "b"]})

    node = connectors_module.Slack_conversations_list(transport=_transport(handler))
    result = await node.run(
        _context(
            config={"limit": 5},
            credentials={"credential": {"value": "xoxb-tok"}},
        )
    )
    assert result.succeeded
    assert result.outputs["result"] == ["a", "b"]
