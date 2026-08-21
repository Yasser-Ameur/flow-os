"""Tests for the Pulse FlowOS nodes against an in-process gRPC broker.

The fake broker/publish servicers run on a real in-process gRPC server, so the
tests exercise real protobuf serialization, the aio transport, and the node
logic without needing a running Pulse binary.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING
from uuid import uuid4

import grpc
import pytest
from flowos_pulse_nodes.nodes import BrokerInfoNode, ConsumeNode, CreateTopicNode, PublishNode
from pulse.v1 import broker_pb2, broker_pb2_grpc, model_pb2, pubsub_pb2, pubsub_pb2_grpc

from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class _FakeBroker(broker_pb2_grpc.BrokerServicer):
    def __init__(self) -> None:
        self.topics: dict[str, model_pb2.Topic] = {}

    async def BrokerInfo(  # noqa: N802
        self, request: broker_pb2.BrokerInfoRequest, context: grpc.aio.ServicerContext
    ) -> broker_pb2.BrokerInfoResponse:
        return broker_pb2.BrokerInfoResponse(
            cluster_id="test-cluster",
            broker_id="b1",
            node_id="n1",
            address="127.0.0.1:9090",
            state=broker_pb2.BROKER_STATE_RUNNING,
            version="0.1.0",
            started_at_ms=1,
            topics=len(self.topics),
        )

    async def CreateTopic(  # noqa: N802
        self, request: broker_pb2.CreateTopicRequest, context: grpc.aio.ServicerContext
    ) -> broker_pb2.CreateTopicResponse:
        if request.name in self.topics:
            await context.abort(
                grpc.StatusCode.ALREADY_EXISTS, f"topic already exists: {request.name}"
            )
        topic = model_pb2.Topic(
            name=request.name, partitions=request.partitions, config=request.config
        )
        self.topics[request.name] = topic
        return broker_pb2.CreateTopicResponse(topic=topic)

    async def ListTopics(  # noqa: N802
        self, request: broker_pb2.ListTopicsRequest, context: grpc.aio.ServicerContext
    ) -> broker_pb2.ListTopicsResponse:
        return broker_pb2.ListTopicsResponse(topics=list(self.topics.values()))

    async def DeleteTopic(  # noqa: N802
        self, request: broker_pb2.DeleteTopicRequest, context: grpc.aio.ServicerContext
    ) -> broker_pb2.DeleteTopicResponse:
        return broker_pb2.DeleteTopicResponse()


class _FakePubSub(pubsub_pb2_grpc.PubSubServicer):
    def __init__(self) -> None:
        self.log: list[tuple[str, int, model_pb2.Message]] = []
        self.cursors: dict[tuple[str, str, int], int] = {}
        self.ack_log: list[pubsub_pb2.AckRequest] = []
        self.fail_topic: str | None = None
        self.fail_ack_consumer: str | None = None
        self.hold_open: bool = False

    async def Publish(  # noqa: N802
        self, request: pubsub_pb2.PublishRequest, context: grpc.aio.ServicerContext
    ) -> pubsub_pb2.PublishResponse:
        if request.topic == self.fail_topic:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"topic not found: {request.topic}")
        base = len(self.log)
        for _, message in enumerate(request.messages):
            self.log.append((request.topic, request.partition, message))
        return pubsub_pb2.PublishResponse(
            topic=request.topic,
            partition=request.partition,
            offsets=list(range(base, base + len(request.messages))),
            first_timestamp_ms=1000,
        )

    async def Subscribe(  # noqa: N802
        self, request: pubsub_pb2.SubscribeRequest, context: grpc.aio.ServicerContext
    ) -> AsyncIterator[pubsub_pb2.SubscribeResponse]:
        if request.topic == self.fail_topic:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"topic not found: {request.topic}")
        matching = [
            (index, message)
            for index, (topic, partition, message) in enumerate(self.log)
            if topic == request.topic and partition == request.partition
        ]
        if request.start_offset:
            matching = [
                (index, message) for index, message in matching if index >= request.start_offset
            ]
        elif (
            request.consumer
            and (request.consumer, request.topic, request.partition) in self.cursors
        ):
            cursor = self.cursors[(request.consumer, request.topic, request.partition)]
            matching = [(index, message) for index, message in matching if index >= cursor]
        for offset, message in matching:
            record = model_pb2.Record(
                topic=request.topic,
                partition=request.partition,
                offset=offset,
                timestamp_ms=2000 + offset,
                message=message,
            )
            yield pubsub_pb2.SubscribeResponse(records=[record])
        if request.follow and self.hold_open:
            await asyncio.Event().wait()

    async def Ack(  # noqa: N802
        self, request: pubsub_pb2.AckRequest, context: grpc.aio.ServicerContext
    ) -> pubsub_pb2.AckResponse:
        if not request.consumer:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid consumer name")
        if request.consumer == self.fail_ack_consumer:
            await context.abort(grpc.StatusCode.INTERNAL, f"ack failed for {request.consumer}")
        key = (request.consumer, request.topic, request.partition)
        current = self.cursors.get(key, -1)
        if request.offset > current:
            self.cursors[key] = request.offset
        self.ack_log.append(
            pubsub_pb2.AckRequest(
                consumer=request.consumer,
                topic=request.topic,
                partition=request.partition,
                offset=request.offset,
            )
        )
        return pubsub_pb2.AckResponse(cursor=self.cursors[key])


@pytest.fixture
async def pulse_server() -> AsyncIterator[tuple[str, _FakeBroker, _FakePubSub]]:
    broker = _FakeBroker()
    pubsub = _FakePubSub()
    server = grpc.aio.server()
    broker_pb2_grpc.add_BrokerServicer_to_server(broker, server)
    pubsub_pb2_grpc.add_PubSubServicer_to_server(pubsub, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    yield f"127.0.0.1:{port}", broker, pubsub
    await server.stop(0)


def _context(
    config: dict[str, object], *, execution_id=None, trace_id: str | None = None
) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id or uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
        trace_id=trace_id,
    )


def _assert_failure(result: NodeResult, message: str) -> None:
    assert not result.succeeded
    assert result.error is not None
    assert message in result.error


async def test_broker_info_success(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, broker, _ = pulse_server
    broker.topics["orders"] = model_pb2.Topic(name="orders", partitions=1)

    result = await BrokerInfoNode().run(_context({"address": address}))
    assert result.succeeded
    assert result.outputs["cluster_id"] == "test-cluster"
    assert result.outputs["broker_id"] == "b1"
    assert result.outputs["state"] == "BROKER_STATE_RUNNING"
    assert result.outputs["version"] == "0.1.0"
    assert result.outputs["topics"] == 1


async def test_broker_info_unreachable() -> None:
    result = await BrokerInfoNode().run(_context({"address": "127.0.0.1:1"}))
    _assert_failure(result, "pulse rpc failed")


async def test_broker_info_invalid_address() -> None:
    result = await BrokerInfoNode().run(_context({"address": ""}))
    _assert_failure(result, "'address'")


async def test_create_topic_success(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, broker, _ = pulse_server
    result = await CreateTopicNode().run(
        _context(
            {
                "address": address,
                "name": "orders",
                "config": {"max_message_bytes": 1024, "cleanup_policy": "delete"},
            }
        )
    )
    assert result.succeeded
    assert result.outputs["name"] == "orders"
    topic = result.outputs["topic"]
    assert topic["partitions"] == 1
    assert topic["config"]["max_message_bytes"] == 1024
    assert topic["config"]["cleanup_policy"] == "delete"
    assert "orders" in broker.topics


async def test_create_topic_already_exists(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, broker, _ = pulse_server
    broker.topics["orders"] = model_pb2.Topic(name="orders", partitions=1)
    result = await CreateTopicNode().run(_context({"address": address, "name": "orders"}))
    _assert_failure(result, "ALREADY_EXISTS")
    _assert_failure(result, "topic already exists: orders")


async def test_create_topic_missing_name() -> None:
    result = await CreateTopicNode().run(_context({}))
    _assert_failure(result, "'name'")


async def test_create_topic_invalid_config() -> None:
    result = await CreateTopicNode().run(_context({"name": "orders", "config": "nope"}))
    _assert_failure(result, "'config'")


async def test_publish_single_message(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    result = await PublishNode().run(
        _context(
            {
                "address": address,
                "topic": "orders",
                "messages": {
                    "key": "user-42",
                    "payload": {"sku": "a1"},
                    "content_type": "application/json",
                },
            }
        )
    )
    assert result.succeeded
    assert result.outputs["topic"] == "orders"
    assert result.outputs["offsets"] == [0]
    assert result.outputs["first_timestamp_ms"] == 1000
    topic, partition, message = pubsub.log[0]
    assert topic == "orders"
    assert partition == 0
    assert message.key == "user-42"
    assert message.payload == b'{"sku":"a1"}'
    assert message.content_type == "application/json"


async def test_publish_batch(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    result = await PublishNode().run(
        _context(
            {
                "address": address,
                "topic": "orders",
                "messages": [
                    {"payload": "one"},
                    {"payload": "two", "headers": {"h": "v"}},
                ],
            }
        )
    )
    assert result.succeeded
    assert result.outputs["offsets"] == [0, 1]
    assert [m.payload for *_, m in pubsub.log] == [b"one", b"two"]


async def test_publish_topic_not_found(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.fail_topic = "missing"
    result = await PublishNode().run(
        _context({"address": address, "topic": "missing", "messages": {"payload": "x"}})
    )
    _assert_failure(result, "NOT_FOUND")
    _assert_failure(result, "topic not found: missing")


async def test_publish_missing_topic() -> None:
    result = await PublishNode().run(_context({"messages": {"payload": "x"}}))
    _assert_failure(result, "'topic'")


async def test_publish_missing_messages() -> None:
    result = await PublishNode().run(_context({"topic": "orders"}))
    _assert_failure(result, "'messages'")


async def test_publish_defaults_trace_and_correlation_from_the_node_context(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    """A published record carries the trace it was published under and the
    publishing node's correlation id — two distinct identifiers."""
    address, _, pubsub = pulse_server
    execution_id = uuid4()
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    result = await PublishNode().run(
        _context(
            {
                "address": address,
                "topic": "orders",
                "messages": [
                    {"payload": "one"},
                    {"payload": "two"},
                ],
            },
            execution_id=execution_id,
            trace_id=trace_id,
        )
    )
    assert result.succeeded
    assert result.outputs["offsets"] == [0, 1]
    for _, _, message in pubsub.log:
        assert message.trace_id == trace_id
        assert message.correlation_id == f"{execution_id}:n1"


async def test_publish_omits_trace_id_when_no_trace_is_active(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    """An untraced run must not fabricate a trace id from an execution id."""
    address, _, pubsub = pulse_server
    execution_id = uuid4()
    result = await PublishNode().run(
        _context(
            {"address": address, "topic": "orders", "messages": [{"payload": "one"}]},
            execution_id=execution_id,
        )
    )
    assert result.succeeded
    for _, _, message in pubsub.log:
        assert message.trace_id == ""
        assert message.correlation_id == f"{execution_id}:n1"


async def test_publish_preserves_explicit_trace_and_correlation(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    execution_id = uuid4()
    result = await PublishNode().run(
        _context(
            {
                "address": address,
                "topic": "orders",
                "messages": [
                    {"payload": "one", "trace_id": "t-1", "correlation_id": "c-1"},
                    {"payload": "two"},
                ],
            },
            execution_id=execution_id,
        )
    )
    assert result.succeeded
    first = pubsub.log[0][2]
    second = pubsub.log[1][2]
    assert first.trace_id == "t-1"
    assert first.correlation_id == "c-1"
    assert second.trace_id == ""
    assert second.correlation_id == f"{execution_id}:n1"


async def test_publish_invalid_headers() -> None:
    result = await PublishNode().run(
        _context({"topic": "orders", "messages": {"payload": "x", "headers": {"h": 5}}})
    )
    _assert_failure(result, "'headers'")


async def test_consume_replays_log(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(key="k1", payload=b"one")))
    pubsub.log.append(("orders", 0, model_pb2.Message(key="k2", payload=b"two")))
    pubsub.log.append(("other", 0, model_pb2.Message(payload=b"ignored")))

    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "max_wait_seconds": 2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 2
    records = result.outputs["records"]
    assert records[0]["offset"] == 0
    assert records[0]["message"]["key"] == "k1"
    assert records[0]["message"]["payload"] == "one"
    assert records[1]["offset"] == 1


async def test_consume_start_offset(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"two")))

    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "start_offset": 1})
    )
    assert result.succeeded
    records = result.outputs["records"]
    assert [record["offset"] for record in records] == [1]
    assert records[0]["message"]["payload"] == "two"


async def test_consume_max_records(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.extend(
        ("orders", 0, model_pb2.Message(payload=str(index).encode())) for index in range(5)
    )
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "max_records": 2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 2
    assert [record["offset"] for record in result.outputs["records"]] == [0, 1]


async def test_consume_empty_log(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, _ = pulse_server
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "max_wait_seconds": 0.2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 0
    assert result.outputs["records"] == []


async def test_consume_follow_stops_at_max_records(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    pubsub.hold_open = True
    pubsub.log.extend(("orders", 0, model_pb2.Message(payload=b"m")) for _ in range(4))
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "follow": True, "max_records": 2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 2


async def test_consume_follow_times_out(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.hold_open = True
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "follow": True, "max_wait_seconds": 0.2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 0
    assert result.outputs["records"] == []


async def test_consume_topic_not_found(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.fail_topic = "missing"
    result = await ConsumeNode().run(_context({"address": address, "topic": "missing"}))
    _assert_failure(result, "NOT_FOUND")


async def test_consume_invalid_follow() -> None:
    result = await ConsumeNode().run(_context({"topic": "orders", "follow": "yes"}))
    _assert_failure(result, "'follow'")


async def test_consume_acks_last_offset(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"two")))

    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1"})
    )
    assert result.succeeded
    assert result.outputs["count"] == 2
    assert len(pubsub.ack_log) == 1
    ack = pubsub.ack_log[0]
    assert ack.consumer == "c1"
    assert ack.topic == "orders"
    assert ack.partition == 0
    assert ack.offset == 2
    assert pubsub.cursors[("c1", "orders", 0)] == 2


async def test_consume_no_ack_without_consumer(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    result = await ConsumeNode().run(_context({"address": address, "topic": "orders"}))
    assert result.succeeded
    assert result.outputs["count"] == 1
    assert pubsub.ack_log == []
    assert pubsub.cursors == {}


async def test_consume_commit_offsets_false_disables_ack(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1", "commit_offsets": False})
    )
    assert result.succeeded
    assert result.outputs["count"] == 1
    assert pubsub.ack_log == []
    assert pubsub.cursors == {}


async def test_consume_ack_failure_fails_node(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    pubsub.fail_ack_consumer = "c1"
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1"})
    )
    _assert_failure(result, "pulse rpc failed")
    _assert_failure(result, "ack failed for c1")


async def test_consume_empty_log_no_ack(pulse_server: tuple[str, _FakeBroker, _FakePubSub]) -> None:
    address, _, pubsub = pulse_server
    result = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1", "max_wait_seconds": 0.2})
    )
    assert result.succeeded
    assert result.outputs["count"] == 0
    assert pubsub.ack_log == []


async def test_consume_resumes_from_committed_cursor(
    pulse_server: tuple[str, _FakeBroker, _FakePubSub],
) -> None:
    address, _, pubsub = pulse_server
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"one")))
    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"two")))

    first = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1"})
    )
    assert first.succeeded
    assert first.outputs["count"] == 2

    second = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1"})
    )
    assert second.succeeded
    assert second.outputs["count"] == 0
    assert second.outputs["records"] == []

    pubsub.log.append(("orders", 0, model_pb2.Message(payload=b"three")))
    third = await ConsumeNode().run(
        _context({"address": address, "topic": "orders", "consumer": "c1"})
    )
    assert third.succeeded
    assert third.outputs["count"] == 1
    assert third.outputs["records"][0]["message"]["payload"] == "three"
    assert third.outputs["records"][0]["offset"] == 2


async def test_consume_invalid_commit_offsets() -> None:
    result = await ConsumeNode().run(_context({"topic": "orders", "commit_offsets": "yes"}))
    _assert_failure(result, "'commit_offsets'")


async def test_consume_missing_topic() -> None:
    result = await ConsumeNode().run(_context({}))
    _assert_failure(result, "'topic'")
