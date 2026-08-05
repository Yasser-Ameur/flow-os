"""Tests for the bundled core node plugins."""

from __future__ import annotations

import json
from uuid import uuid4

import httpx
import pytest

from flowforge.infrastructure.nodes import (
    ConditionNode,
    ConstantNode,
    DelayNode,
    FailNode,
    HttpRequestNode,
    NoopNode,
    TemplateNode,
)
from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge_sdk import NodeContext, NodeManifest, NodeResult


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        **kwargs,
    )


async def _run(node: object, **kwargs: object) -> NodeResult:
    return await node.run(_context(**kwargs))  # type: ignore[attr-defined]


# --- core.constant ----------------------------------------------------------


async def test_constant_emits_configured_value() -> None:
    result = await _run(ConstantNode(), config={"value": {"answer": 42}})
    assert result.succeeded
    assert result.outputs == {"answer": 42}


async def test_constant_defaults_to_none() -> None:
    result = await _run(ConstantNode(), config={})
    assert result.succeeded
    assert result.outputs == {"value": None}


def test_constant_manifest() -> None:
    manifest = ConstantNode.manifest
    assert isinstance(manifest, NodeManifest)
    assert manifest.node_type == "core.constant"
    assert manifest.output_keys == ("value",)


# --- core.delay -------------------------------------------------------------


async def test_delay_passes_inputs_through(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr("flowforge.infrastructure.nodes.delay.asyncio.sleep", fake_sleep)
    result = await _run(
        DelayNode(),
        config={"seconds": 3},
        inputs={"up": {"v": 1}},
        workflow_inputs={"seed": {"v": 1}},
    )
    assert result.succeeded
    assert slept == [3.0]
    assert result.outputs == {"v": 1, "seed": {"v": 1}}


async def test_delay_skips_sleep_for_zero() -> None:
    result = await _run(DelayNode(), config={"seconds": 0}, inputs={"up": {"v": 1}})
    assert result.succeeded
    assert result.outputs == {"v": 1}


async def test_delay_rejects_non_number_seconds() -> None:
    result = await _run(DelayNode(), config={"seconds": "fast"})
    assert not result.succeeded
    assert "seconds" in (result.error or "")


# --- core.http.request ------------------------------------------------------


def _http_transport(handler: object) -> httpx.AsyncBaseTransport:
    return httpx.MockTransport(handler)  # type: ignore[arg-type]


async def test_http_get_parses_json_response() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url == "https://example.com/api"
        assert request.method == "GET"
        assert request.headers.get("x-api") == "k"
        return httpx.Response(200, json={"ok": True}, headers={"X-Custom": "yes"})

    node = HttpRequestNode(transport=_http_transport(handler))
    result = await node.run(
        _context(config={"url": "https://example.com/api", "headers": {"X-Api": "k"}})
    )
    assert result.succeeded
    assert result.outputs["status"] == 200
    assert result.outputs["body"] == {"ok": True}
    assert result.outputs["headers"]["x-custom"] == "yes"


async def test_http_non_json_body_returned_as_text() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="plain text")

    node = HttpRequestNode(transport=_http_transport(handler))
    result = await node.run(_context(config={"url": "https://example.com/"}))
    assert result.succeeded
    assert result.outputs["body"] == "plain text"


async def test_http_sends_json_and_text_bodies() -> None:
    seen: list[object] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("content-type") == "application/json":
            seen.append(json.loads(request.content))
        else:
            seen.append(request.content.decode())
        return httpx.Response(204)

    node = HttpRequestNode(transport=_http_transport(handler))

    json_result = await node.run(
        _context(config={"url": "https://example.com/", "method": "POST", "body": {"a": 1}})
    )
    assert json_result.succeeded
    assert seen[0] == {"a": 1}

    text_result = await node.run(
        _context(config={"url": "https://example.com/", "method": "POST", "body": "abc"})
    )
    assert text_result.succeeded
    assert seen[1] == "abc"


async def test_http_uppercases_method() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "PUT"
        return httpx.Response(204)

    node = HttpRequestNode(transport=_http_transport(handler))
    result = await node.run(
        _context(config={"url": "https://example.com/", "method": "put", "body": "x"})
    )
    assert result.succeeded


async def test_http_reports_transport_failures() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    node = HttpRequestNode(transport=_http_transport(handler))
    result = await node.run(_context(config={"url": "https://example.com/"}))
    assert not result.succeeded
    assert "boom" in (result.error or "")


async def test_http_rejects_missing_url() -> None:
    result = await _run(HttpRequestNode(), config={})
    assert not result.succeeded
    assert "url" in (result.error or "")


async def test_http_rejects_invalid_timeout() -> None:
    result = await _run(HttpRequestNode(), config={"url": "https://example.com/", "timeout": "x"})
    assert not result.succeeded
    assert "timeout" in (result.error or "")


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://example.com/x", "gopher://h/x"])
async def test_http_rejects_non_http_schemes(url: str) -> None:
    result = await _run(HttpRequestNode(), config={"url": url})
    assert not result.succeeded
    assert "scheme" in (result.error or "")


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost:8080/x",
        "http://127.0.0.1/x",
        "http://10.0.0.5/x",
        "http://192.168.1.1/x",
        "http://169.254.10.10/x",
        "http://[::1]/x",
        "http://0.0.0.0/x",
    ],
)
async def test_http_rejects_private_and_loopback_addresses(url: str) -> None:
    result = await _run(HttpRequestNode(), config={"url": url})
    assert not result.succeeded
    assert "not allowed" in (result.error or "")


async def test_http_allows_public_addresses() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="ok")

    node = HttpRequestNode(transport=_http_transport(handler))
    result = await node.run(_context(config={"url": "http://93.184.216.34/"}))
    assert result.succeeded
    assert result.outputs["body"] == "ok"


def test_http_manifest() -> None:
    manifest = HttpRequestNode.manifest
    assert manifest.node_type == "core.http.request"
    assert manifest.output_keys == ("status", "headers", "body")


# --- core.template ----------------------------------------------------------


async def test_template_renders_flat_variables() -> None:
    result = await _run(
        TemplateNode(), config={"template": "Hello $name!"}, inputs={"n": {"name": "Ada"}}
    )
    assert result.succeeded
    assert result.outputs == {"text": "Hello Ada!"}


async def test_template_renders_dotted_paths() -> None:
    result = await _run(
        TemplateNode(),
        config={"template": "total $order.total"},
        inputs={"n": {"order": {"total": 9.5}}},
    )
    assert result.succeeded
    assert result.outputs == {"text": "total 9.5"}


async def test_template_reads_workflow_payload() -> None:
    result = await _run(
        TemplateNode(), config={"template": "hi $workflow.user"}, workflow_inputs={"user": "Bob"}
    )
    assert result.succeeded
    assert result.outputs == {"text": "hi Bob"}


async def test_template_escapes_dollar_sign() -> None:
    result = await _run(TemplateNode(), config={"template": "cost: $$5"}, inputs={})
    assert result.succeeded
    assert result.outputs == {"text": "cost: $5"}


async def test_template_renders_structured_values_as_json() -> None:
    result = await _run(
        TemplateNode(), config={"template": "payload $item"}, inputs={"n": {"item": {"a": 1}}}
    )
    assert result.succeeded
    assert result.outputs == {"text": 'payload {"a":1}'}


async def test_template_missing_variable_fails() -> None:
    result = await _run(TemplateNode(), config={"template": "$missing"})
    assert not result.succeeded
    assert "unknown template variable" in (result.error or "")


async def test_template_rejects_blank_template() -> None:
    result = await _run(TemplateNode(), config={"template": "   "})
    assert not result.succeeded
    assert "template" in (result.error or "")


# --- core.condition ---------------------------------------------------------


async def test_condition_true_result_passes_value() -> None:
    result = await _run(
        ConditionNode(), config={"expression": "input.amount >= 100"}, inputs={"n": {"amount": 150}}
    )
    assert result.succeeded
    assert result.outputs["result"] is True
    assert result.outputs["value"] == {"amount": 150}


async def test_condition_false_result() -> None:
    result = await _run(
        ConditionNode(), config={"expression": "input.amount >= 100"}, inputs={"n": {"amount": 1}}
    )
    assert result.succeeded
    assert result.outputs["result"] is False


async def test_condition_references_workflow_payload() -> None:
    result = await _run(
        ConditionNode(),
        config={"expression": "workflow.env == 'prod'"},
        workflow_inputs={"env": "prod"},
    )
    assert result.succeeded
    assert result.outputs["result"] is True


async def test_condition_strips_curly_braces() -> None:
    result = await _run(
        ConditionNode(), config={"expression": "{{ input.ok }}"}, inputs={"n": {"ok": True}}
    )
    assert result.succeeded
    assert result.outputs["result"] is True


async def test_condition_invalid_expression_fails() -> None:
    result = await _run(ConditionNode(), config={"expression": "input.nope == 1"})
    assert not result.succeeded
    assert "expression" in (result.error or "")


async def test_condition_rejects_blank_expression() -> None:
    result = await _run(ConditionNode(), config={"expression": ""})
    assert not result.succeeded
    assert "expression" in (result.error or "")


# --- core.fail --------------------------------------------------------------


async def test_fail_returns_configured_message() -> None:
    result = await _run(FailNode(), config={"message": "boom"})
    assert not result.succeeded
    assert result.error == "boom"


async def test_fail_returns_default_message() -> None:
    result = await _run(FailNode(), config={})
    assert not result.succeeded
    assert result.error == "node failed"


# --- merge_inputs -----------------------------------------------------------


def test_merge_inputs_flattens_upstream_outputs() -> None:
    merged = merge_inputs(
        {"a": {"name": "Ada"}, "b": {"age": 37}, "c": "raw"},
        {"env": "prod"},
    )
    assert merged == {"name": "Ada", "age": 37, "c": "raw", "env": "prod"}


def test_merge_inputs_workflow_wins_on_conflicts() -> None:
    merged = merge_inputs({"a": {"name": "Ada"}}, {"name": "Global"})
    assert merged == {"name": "Global"}


# --- registry parity --------------------------------------------------------


def test_core_nodes_export_expected_types() -> None:
    nodes = {
        ConstantNode.manifest.node_type: ConstantNode,
        DelayNode.manifest.node_type: DelayNode,
        HttpRequestNode.manifest.node_type: HttpRequestNode,
        TemplateNode.manifest.node_type: TemplateNode,
        ConditionNode.manifest.node_type: ConditionNode,
        FailNode.manifest.node_type: FailNode,
        NoopNode.manifest.node_type: NoopNode,
    }
    assert nodes == {
        "core.constant": ConstantNode,
        "core.delay": DelayNode,
        "core.http.request": HttpRequestNode,
        "core.template": TemplateNode,
        "core.condition": ConditionNode,
        "core.fail": FailNode,
        "core.noop": NoopNode,
    }
