"""Optional live integration tests for the Pulse FlowOS nodes.

These tests exercise the nodes against a real Pulse broker and skip
automatically unless ``PULSE_ADDR`` is set and answers. They never depend on
an external internet service: the probe only opens a TCP connection to that
one target, and an unset variable means the suite is not opted in, whatever
is listening on the default port.

Start a Pulse broker first (``go run ./cmd/pulse`` inside the Pulse checkout,
which listens on ``127.0.0.1:9090`` by default), then::

    PULSE_ADDR=127.0.0.1:9090 uv run --package flowforge pytest examples/pulse_nodes/tests -q

The suite is environment-gated, so it is safe (and green) to run without a
live broker: reachability is probed once at import time.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Mapping
from uuid import uuid4

import pytest
from flowos_pulse_nodes.nodes import BrokerInfoNode, ConsumeNode, CreateTopicNode, PublishNode

from flowforge_sdk import NodeContext, NodeResult

PULSE_ADDR = os.environ.get("PULSE_ADDR")
_PROBE_TIMEOUT = 2.0


def _broker_reachable() -> bool:
    if not PULSE_ADDR:
        return False
    host, _, port = PULSE_ADDR.rpartition(":")
    try:
        with socket.create_connection((host, int(port)), timeout=_PROBE_TIMEOUT):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not _broker_reachable(),
    reason=f"no reachable Pulse broker at {PULSE_ADDR or '<unset>'} (set PULSE_ADDR)",
)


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


@pytest.fixture(scope="module")
def pulse_topic() -> str:
    return f"flowos-it-{uuid4().hex[:8]}"


@pytest.fixture(scope="module")
def pulse_cursor_topic() -> str:
    return f"flowos-cursor-{uuid4().hex[:8]}"


async def test_integration_broker_info() -> None:
    outputs = await _expect_success(await BrokerInfoNode().run(_context({"address": PULSE_ADDR})))
    assert isinstance(outputs["cluster_id"], str)
    assert outputs["cluster_id"]
    assert isinstance(outputs["state"], str)


async def test_integration_create_publish_consume(pulse_topic: str) -> None:
    create = await _expect_success(
        await CreateTopicNode().run(
            _context({"address": PULSE_ADDR, "name": pulse_topic, "partitions": 1})
        )
    )
    assert create["name"] == pulse_topic

    publish = await _expect_success(
        await PublishNode().run(
            _context(
                {
                    "address": PULSE_ADDR,
                    "topic": pulse_topic,
                    "messages": [
                        {"payload": "hello"},
                        {"payload": "world"},
                    ],
                }
            )
        )
    )
    assert publish["topic"] == pulse_topic
    assert list(publish["offsets"]) == [0, 1]

    consume = await _expect_success(
        await ConsumeNode().run(
            _context(
                {
                    "address": PULSE_ADDR,
                    "topic": pulse_topic,
                    "max_records": 10,
                    "max_wait_seconds": 5,
                }
            )
        )
    )
    assert consume["count"] == 2
    records = list(consume["records"])
    assert [record["message"]["payload"] for record in records] == ["hello", "world"]
    assert all(record["message"]["event_id"] for record in records)


async def test_integration_event_id_must_be_ulid(pulse_topic: str) -> None:
    result = await PublishNode().run(
        _context(
            {
                "address": PULSE_ADDR,
                "topic": pulse_topic,
                "messages": [{"payload": "x", "event_id": "evt-1"}],
            }
        )
    )
    assert not result.succeeded
    assert "invalid event id" in (result.error or "")


async def test_integration_consumer_cursor_advances(pulse_cursor_topic: str) -> None:
    consumer = f"flowos-it-consumer-{uuid4().hex[:8]}"
    await _expect_success(
        await CreateTopicNode().run(
            _context({"address": PULSE_ADDR, "name": pulse_cursor_topic, "partitions": 1})
        )
    )
    publish = await _expect_success(
        await PublishNode().run(
            _context(
                {
                    "address": PULSE_ADDR,
                    "topic": pulse_cursor_topic,
                    "messages": [
                        {"payload": "a", "key": "k1"},
                        {"payload": "b", "key": "k2"},
                    ],
                }
            )
        )
    )
    assert list(publish["offsets"]) == [0, 1]

    first = await _expect_success(
        await ConsumeNode().run(
            _context(
                {
                    "address": PULSE_ADDR,
                    "topic": pulse_cursor_topic,
                    "consumer": consumer,
                    "max_wait_seconds": 5,
                }
            )
        )
    )
    assert first["count"] == 2
    assert [record["message"]["key"] for record in first["records"]] == ["k1", "k2"]

    second = await _expect_success(
        await ConsumeNode().run(
            _context(
                {
                    "address": PULSE_ADDR,
                    "topic": pulse_cursor_topic,
                    "consumer": consumer,
                    "max_wait_seconds": 5,
                }
            )
        )
    )
    assert second["count"] == 0
    assert second["records"] == []
