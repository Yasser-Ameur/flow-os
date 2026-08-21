"""Tests for the NotiFly FlowOS nodes."""

from __future__ import annotations

import json
from collections.abc import Callable
from uuid import uuid4

import httpx

from flowforge_sdk import NodeContext, NodeResult
from flowos_notifly_nodes.nodes import (
    DEFAULT_BASE_URL,
    CancelNode,
    PollNode,
    PreviewNode,
    SendNode,
)

Handler = Callable[[httpx.Request], httpx.Response]

API_KEY = "notifly_test_key"

NOTIFICATION = {
    "id": "3f8e9f3e-1d3a-4f0b-8d9a-2c3d4e5f6a7b",
    "template_id": "a1b2c3d4-0000-0000-0000-000000000000",
    "event": "user_welcome",
    "variables": {"name": "Alice"},
    "status": "pending",
    "scheduled_at": None,
    "correlation_id": "corr-123",
    "created_at": "2026-01-01T00:00:00Z",
    "updated_at": "2026-01-01T00:00:00Z",
}

DELIVERY = {
    "id": "b2c3d4e5-1111-1111-1111-111111111111",
    "notification_id": NOTIFICATION["id"],
    "channel_type": "email",
    "provider": "smtp",
    "recipient": "alice@example.com",
    "subject": "Hi Alice",
    "body": "Welcome, Alice!",
    "status": "pending",
    "attempts": 0,
    "next_attempt_at": None,
    "last_error": None,
    "provider_message_id": None,
    "created_at": "2026-01-01T00:00:00Z",
    "updated_at": "2026-01-01T00:00:00Z",
}


def _context(config: dict[str, object], *, execution_id=None, credentials=None) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id or uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
        credentials=credentials or {},
    )


def _assert_failure(result: NodeResult, message: str) -> None:
    assert not result.succeeded
    assert result.error is not None
    assert message in result.error


def _auth_headers(request: httpx.Request) -> None:
    assert request.headers["X-Notifly-Key"] == API_KEY


async def test_send_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/v1/notifications"
        _auth_headers(request)
        assert request.headers.get("Idempotency-Key") == "welcome-1"
        assert request.headers.get("X-Correlation-ID") == "corr-123"
        payload = json.loads(request.read())
        assert payload["event"] == "user_welcome"
        assert payload["recipients"] == {"email": "alice@example.com"}
        assert payload["template_id"] == NOTIFICATION["template_id"]
        assert payload["variables"] == {"name": "Alice"}
        assert "scheduled_at" not in payload
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "template_id": NOTIFICATION["template_id"],
                "variables": {"name": "Alice"},
                "recipients": {"email": "alice@example.com"},
                "idempotency_key": "welcome-1",
                "correlation_id": "corr-123",
            }
        )
    )
    assert result.succeeded
    assert result.outputs["notification_id"] == NOTIFICATION["id"]
    assert result.outputs["status"] == "pending"
    assert result.outputs["correlation_id"] == "corr-123"
    assert result.outputs["deliveries"][0]["recipient"] == "alice@example.com"


async def test_send_scheduled_at_passthrough() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.read())
        assert payload["scheduled_at"] == "2026-02-01T10:00:00Z"
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "scheduled_at": "2026-02-01T10:00:00Z",
            }
        )
    )
    assert result.succeeded


async def test_send_idempotent_replay_accepted() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Idempotency-Key"] == "welcome-1"
        return httpx.Response(200, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "idempotency_key": "welcome-1",
            }
        )
    )
    assert result.succeeded
    assert result.outputs["notification_id"] == NOTIFICATION["id"]


async def test_send_auto_idempotency_and_correlation_defaults() -> None:
    execution_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.read())
        assert set(payload) == {"event", "recipients"}
        # Per node, not per run: two send nodes in one workflow must not
        # collide on one idempotency key.
        assert request.headers["Idempotency-Key"] == f"{execution_id}:n1"
        assert request.headers["X-Correlation-ID"] == f"{execution_id}:n1"
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            execution_id=execution_id,
        )
    )
    assert result.succeeded


async def test_send_explicit_idempotency_overrides_default() -> None:
    execution_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Idempotency-Key"] == "welcome-1"
        assert request.headers["X-Correlation-ID"] == f"{execution_id}:n1"
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "idempotency_key": "welcome-1",
            },
            execution_id=execution_id,
        )
    )
    assert result.succeeded


async def test_send_explicit_correlation_overrides_default() -> None:
    execution_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Idempotency-Key"] == f"{execution_id}:n1"
        assert request.headers["X-Correlation-ID"] == "corr-123"
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "correlation_id": "corr-123",
            },
            execution_id=execution_id,
        )
    )
    assert result.succeeded


async def test_send_auto_identity_stable_across_retries() -> None:
    """A retry must reuse the key so NotiFly replays instead of re-sending."""
    execution_id = uuid4()
    seen_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_keys.append(request.headers["Idempotency-Key"])
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    node = SendNode(transport=httpx.MockTransport(handler))
    for attempt in (1, 2, 3):
        result = await node.run(
            NodeContext(
                workflow_id=uuid4(),
                execution_id=execution_id,
                node_id="n1",
                node_name="node",
                attempt=attempt,
                config={
                    "api_key": API_KEY,
                    "event": "user_welcome",
                    "recipients": {"email": "a@example.com"},
                },
            )
        )
        assert result.succeeded
    assert seen_keys == [f"{execution_id}:n1"] * 3


async def test_send_auto_identity_differs_between_nodes_of_one_run() -> None:
    """Two send nodes in one workflow are two side effects, not a replay."""
    execution_id = uuid4()
    seen_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_keys.append(request.headers["Idempotency-Key"])
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    node = SendNode(transport=httpx.MockTransport(handler))
    for node_id in ("welcome", "receipt"):
        result = await node.run(
            NodeContext(
                workflow_id=uuid4(),
                execution_id=execution_id,
                node_id=node_id,
                node_name=node_id,
                attempt=1,
                config={
                    "api_key": API_KEY,
                    "event": "user_welcome",
                    "recipients": {"email": "a@example.com"},
                },
            )
        )
        assert result.succeeded
    assert seen_keys == [f"{execution_id}:welcome", f"{execution_id}:receipt"]
    assert len(set(seen_keys)) == 2


async def test_send_forwards_trace_context_as_traceparent() -> None:
    """A real trace id travels to NotiFly as a W3C traceparent header."""
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(request.headers)
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        NodeContext(
            workflow_id=uuid4(),
            execution_id=uuid4(),
            node_id="n1",
            node_name="node",
            attempt=1,
            config={
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            trace_id=trace_id,
        )
    )
    assert result.succeeded
    assert seen["traceparent"].startswith(f"00-{trace_id}-")


async def test_send_omits_traceparent_without_a_trace() -> None:
    """No active trace must not produce a fabricated all-zero traceparent."""
    seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(request.headers)
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            }
        )
    )
    assert result.succeeded
    assert "traceparent" not in seen


async def test_send_missing_event() -> None:
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context({"api_key": API_KEY, "recipients": {"email": "a@example.com"}})
    )
    _assert_failure(result, "'event'")


async def test_send_missing_recipients() -> None:
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context({"api_key": API_KEY, "event": "user_welcome"})
    )
    _assert_failure(result, "'recipients'")


async def test_send_invalid_channel() -> None:
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"pigeon": "a@example.com"},
            }
        )
    )
    _assert_failure(result, "email, slack, discord")


async def test_send_invalid_recipient_address() -> None:
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context({"api_key": API_KEY, "event": "user_welcome", "recipients": {"email": 42}})
    )
    _assert_failure(result, "non-empty strings")


async def test_send_missing_api_key() -> None:
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context({"event": "user_welcome", "recipients": {"email": "a@example.com"}})
    )
    _assert_failure(result, "'api_key'")


async def test_send_http_error_reports_detail() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            409,
            json={
                "type": "https://notifly.dev/errors/idempotency_conflict",
                "detail": "key reused",
            },
        )

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "idempotency_key": "dup",
            }
        )
    )
    _assert_failure(result, "HTTP 409")
    _assert_failure(result, "key reused")


async def test_send_uses_credential_api_key() -> None:
    secret = "credential_secret_value"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Notifly-Key"] == secret
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            credentials={"notifly.api_key": {"value": secret}},
        )
    )
    assert result.succeeded


async def test_send_credential_falls_back_to_config() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Notifly-Key"] == API_KEY
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            credentials={},
        )
    )
    assert result.succeeded


async def test_send_credential_secret_not_in_outputs() -> None:
    secret = "credential_secret_value"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            credentials={"notifly.api_key": {"value": secret}},
        )
    )
    assert result.succeeded
    assert secret not in json.dumps(dict(result.outputs))


async def test_send_credential_secret_not_in_error() -> None:
    secret = "credential_secret_value"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"detail": "unauthorized"})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
            },
            credentials={"notifly.api_key": {"value": secret}},
        )
    )
    _assert_failure(result, "HTTP 401")
    assert secret not in (result.error or "")
    assert secret not in json.dumps(dict(result.outputs))


async def test_send_connection_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {"api_key": API_KEY, "event": "user_welcome", "recipients": {"email": "a@example.com"}}
        )
    )
    _assert_failure(result, "request failed")


async def test_send_invalid_payload() -> None:
    result = await SendNode(
        transport=httpx.MockTransport(lambda _: httpx.Response(201, json={}))
    ).run(
        _context(
            {"api_key": API_KEY, "event": "user_welcome", "recipients": {"email": "a@example.com"}}
        )
    )
    _assert_failure(result, "unexpected payload")


async def test_poll_terminal_on_first_check() -> None:
    terminal = {**NOTIFICATION, "status": "sent"}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/v1/notifications/3f8e9f3e-1d3a-4f0b-8d9a-2c3d4e5f6a7b"
        _auth_headers(request)
        return httpx.Response(200, json={"notification": terminal, "deliveries": [DELIVERY]})

    result = await PollNode(transport=httpx.MockTransport(handler)).run(
        _context({"api_key": API_KEY, "notification_id": NOTIFICATION["id"]})
    )
    assert result.succeeded
    assert result.outputs["status"] == "sent"
    assert result.outputs["terminal"] is True


async def test_poll_polls_until_terminal() -> None:
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        status = "sent" if calls["count"] >= 2 else "pending"
        body = {**NOTIFICATION, "status": status}
        return httpx.Response(200, json={"notification": body, "deliveries": [DELIVERY]})

    result = await PollNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "notification_id": NOTIFICATION["id"],
                "poll_interval_seconds": 0.001,
                "max_wait_seconds": 5,
            }
        )
    )
    assert result.succeeded
    assert calls["count"] >= 2
    assert result.outputs["status"] == "sent"
    assert result.outputs["terminal"] is True


async def test_poll_times_out_with_terminal_false() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"notification": {**NOTIFICATION, "status": "pending"}, "deliveries": [DELIVERY]},
        )

    result = await PollNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "notification_id": NOTIFICATION["id"],
                "poll_interval_seconds": 0.001,
                "max_wait_seconds": 0.001,
            }
        )
    )
    assert result.succeeded
    assert result.outputs["terminal"] is False
    assert result.outputs["status"] == "pending"


async def test_poll_missing_notification_id() -> None:
    result = await PollNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context({"api_key": API_KEY})
    )
    _assert_failure(result, "'notification_id'")


async def test_poll_not_found_failure() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"detail": "Notification not found"})

    result = await PollNode(transport=httpx.MockTransport(handler)).run(
        _context({"api_key": API_KEY, "notification_id": NOTIFICATION["id"]})
    )
    _assert_failure(result, "HTTP 404")
    _assert_failure(result, "Notification not found")


async def test_poll_invalid_interval() -> None:
    result = await PollNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context(
            {"api_key": API_KEY, "notification_id": NOTIFICATION["id"], "poll_interval_seconds": 0}
        )
    )
    _assert_failure(result, "'poll_interval_seconds'")


async def test_cancel_success() -> None:
    cancelled = {**NOTIFICATION, "status": "cancelled"}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/v1/notifications/3f8e9f3e-1d3a-4f0b-8d9a-2c3d4e5f6a7b/cancel"
        _auth_headers(request)
        return httpx.Response(200, json={"notification": cancelled, "deliveries": [DELIVERY]})

    result = await CancelNode(transport=httpx.MockTransport(handler)).run(
        _context({"api_key": API_KEY, "notification_id": NOTIFICATION["id"]})
    )
    assert result.succeeded
    assert result.outputs["status"] == "cancelled"
    assert result.outputs["notification_id"] == NOTIFICATION["id"]


async def test_cancel_missing_notification_id() -> None:
    result = await CancelNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context({"api_key": API_KEY})
    )
    _assert_failure(result, "'notification_id'")


async def test_preview_success() -> None:
    template_id = "a1b2c3d4-0000-0000-0000-000000000000"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == f"/v1/templates/{template_id}/preview"
        _auth_headers(request)
        payload = json.loads(request.read())
        assert payload["variables"] == {"name": "Alice"}
        return httpx.Response(
            200,
            json={
                "channels": {
                    "email": {"subject": "Hi Alice", "body": "Welcome, Alice!"},
                    "slack": {"subject": None, "body": "Welcome Alice"},
                }
            },
        )

    result = await PreviewNode(transport=httpx.MockTransport(handler)).run(
        _context({"api_key": API_KEY, "template_id": template_id, "variables": {"name": "Alice"}})
    )
    assert result.succeeded
    assert result.outputs["channels"]["email"]["subject"] == "Hi Alice"
    assert result.outputs["channels"]["slack"]["body"] == "Welcome Alice"


async def test_preview_missing_template_id() -> None:
    result = await PreviewNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context({"api_key": API_KEY})
    )
    _assert_failure(result, "'template_id'")


async def test_preview_template_not_found() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"detail": "Template not found"})

    result = await PreviewNode(transport=httpx.MockTransport(handler)).run(
        _context({"api_key": API_KEY, "template_id": "a1b2c3d4-0000-0000-0000-000000000000"})
    )
    _assert_failure(result, "HTTP 404")


async def test_preview_invalid_payload() -> None:
    result = await PreviewNode(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={}))
    ).run(_context({"api_key": API_KEY, "template_id": "a1b2c3d4-0000-0000-0000-000000000000"}))
    _assert_failure(result, "unexpected payload")


async def test_base_url_may_not_target_an_undeclared_internal_host() -> None:
    """An authenticated integration node must not become an SSRF primitive."""
    result = await SendNode(transport=httpx.MockTransport(lambda _: httpx.Response(201))).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "base_url": "http://169.254.169.254",
            }
        )
    )

    _assert_failure(result, "non-public host")


async def test_base_url_may_target_the_operator_configured_default() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"notification": NOTIFICATION, "deliveries": [DELIVERY]})

    result = await SendNode(transport=httpx.MockTransport(handler)).run(
        _context(
            {
                "api_key": API_KEY,
                "event": "user_welcome",
                "recipients": {"email": "a@example.com"},
                "base_url": DEFAULT_BASE_URL,
            }
        )
    )

    assert result.succeeded
