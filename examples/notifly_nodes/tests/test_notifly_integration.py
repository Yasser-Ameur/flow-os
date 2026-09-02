"""Optional live integration tests for the NotiFly FlowOS nodes.

These tests exercise the nodes against a real NotiFly instance and skip
automatically unless ``NOTIFLY_URL`` is set and answers. They never depend on
an external internet service: the probe only checks that one target and its
database readiness endpoint, and an unset variable means the suite is not
opted in, whatever is listening on the default port.

Run a local NotiFly instance first (``uv run alembic upgrade head`` then
``uv run uvicorn notifly.main:app`` inside the NotiFly checkout), then::

    NOTIFLY_URL=http://127.0.0.1:8000 uv run --package flowforge \
        pytest examples/notifly_nodes/tests -q

The suite is environment-gated, so it is safe (and green) to run without a
live NotiFly: reachability is probed once at import time.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from uuid import uuid4

import httpx
import pytest

from flowforge_sdk import NodeContext, NodeResult
from flowos_notifly_nodes.nodes import CancelNode, PollNode, PreviewNode, SendNode

NOTIFLY_URL = os.environ.get("NOTIFLY_URL")
_PROBE_TIMEOUT = 2.0

TEMPLATE_BODY = {
    "name": "welcome",
    "event": "user_welcome",
    "variables": [{"name": "name", "type": "string", "required": True}],
    "channels": {
        "email": {"subject": "Hi {{ name }}", "body": "Welcome, {{ name }}!"},
        "slack": {"subject": None, "body": "Welcome {{ name }}"},
    },
}


def _instance_reachable() -> bool:
    if not NOTIFLY_URL:
        return False
    try:
        with httpx.Client(timeout=_PROBE_TIMEOUT) as client:
            response = client.get(f"{NOTIFLY_URL}/health/ready")
            return response.status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(
    not _instance_reachable(),
    reason=f"no reachable NotiFly instance at {NOTIFLY_URL or '<unset>'} (set NOTIFLY_URL)",
)


@pytest.fixture(scope="module")
def notifly_env() -> dict[str, str]:
    """Create a NotiFly application and template, returning their keys."""
    with httpx.Client(timeout=_PROBE_TIMEOUT * 5) as client:
        try:
            app_response = client.post(
                f"{NOTIFLY_URL}/v1/apps", json={"name": f"flowos-it-{uuid4().hex[:8]}"}
            )
        except httpx.HTTPError:
            pytest.skip(f"NotiFly instance at {NOTIFLY_URL} stopped after collection")
        if app_response.status_code != 201:
            pytest.skip(f"target at {NOTIFLY_URL} is reachable but is not a ready NotiFly API")
        app_body = app_response.json()
        api_key = app_body["api_key"]
        headers = {"X-Notifly-Key": api_key}
        template = client.post(f"{NOTIFLY_URL}/v1/templates", json=TEMPLATE_BODY, headers=headers)
        assert template.status_code == 201, template.text
        return {
            "api_key": api_key,
            "template_id": template.json()["id"],
            "base_url": NOTIFLY_URL,
        }


def _context(config: dict[str, object]) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
    )


async def _expect_success(result: NodeResult) -> Mapping[str, object]:
    assert result.succeeded, result.error
    assert isinstance(result.outputs, Mapping)
    return result.outputs


async def test_integration_preview(notifly_env: dict[str, str]) -> None:
    outputs = await _expect_success(
        await PreviewNode().run(
            _context(
                {
                    "api_key": notifly_env["api_key"],
                    "base_url": notifly_env["base_url"],
                    "template_id": notifly_env["template_id"],
                    "variables": {"name": "Alice"},
                }
            )
        )
    )
    channels = outputs["channels"]
    assert isinstance(channels, Mapping)
    assert channels["email"]["subject"] == "Hi Alice"
    assert channels["email"]["body"] == "Welcome, Alice!"


async def test_integration_send_poll_cancel(notifly_env: dict[str, str]) -> None:
    config: dict[str, object] = {
        "api_key": notifly_env["api_key"],
        "base_url": notifly_env["base_url"],
        "event": "user_welcome",
        "template_id": notifly_env["template_id"],
        "variables": {"name": "Alice"},
        "recipients": {"email": "alice@example.com", "slack": "https://hooks.example/integration"},
        "idempotency_key": f"it-{uuid4().hex}",
    }
    send = await _expect_success(await SendNode().run(_context(config)))
    notification_id = send["notification_id"]
    assert isinstance(notification_id, str)
    assert send["status"] == "pending"

    replay = await _expect_success(await SendNode().run(_context(config)))
    assert replay["notification_id"] == notification_id

    cancel = await _expect_success(
        await CancelNode().run(
            _context(
                {
                    "api_key": notifly_env["api_key"],
                    "base_url": notifly_env["base_url"],
                    "notification_id": notification_id,
                }
            )
        )
    )
    assert cancel["status"] == "cancelled"

    poll = await _expect_success(
        await PollNode().run(
            _context(
                {
                    "api_key": notifly_env["api_key"],
                    "base_url": notifly_env["base_url"],
                    "notification_id": notification_id,
                    "poll_interval_seconds": 0.2,
                    "max_wait_seconds": 10,
                }
            )
        )
    )
    assert poll["status"] == "cancelled"
    assert poll["terminal"] is True
