"""Pulse pub/sub broker nodes for FlowOS.

Each node performs one gRPC call against a Pulse broker and exposes the
response as node outputs. The engine interpolates ``{{ workflow.key }}``
placeholders in configuration strings before a node runs, so ``topic``,
``address`` and the message fields may reference run payload data.

Nodes fail with a descriptive :class:`NodeResult.failure` when a configuration
value is malformed or the broker answers with a gRPC error. The consume node
never fails when its time budget elapses without new records: it returns
whatever was collected, so downstream nodes can decide how to proceed.

Delivery semantics
------------------

These nodes deliberately claim no more than Pulse and FlowOS jointly provide.

*Publishing is at-least-once.* If ``Publish`` times out or the connection
drops after the broker appended the batch, FlowOS retries the node and the
messages are appended a second time. Pulse does not deduplicate on
``event_id``, so set an ``event_id`` your consumers can use to discard
duplicates when exactly-once matters.

*Consuming is at-least-once, and only when offsets are committed.* The node
reads a bounded window of records, then acknowledges the offset after the last
one. Two crash windows exist and neither can be closed from inside the plugin:

* **Between consume and ack** — the records were returned to the workflow but
  the cursor did not advance, so a re-run re-delivers them. Duplicates.
* **Between ack and the FlowOS checkpoint** — the cursor advanced but the
  workflow never recorded the batch, so a re-run resumes *after* records the
  workflow never processed. Loss.

Set ``commit_offsets: false`` and drive the cursor from ``start_offset`` when
a workflow must own its own progress and cannot tolerate the second window.
Downstream nodes should treat records as idempotently processable either way;
``first_offset``/``last_offset``/``committed_offset`` are returned so a
workflow can reason about exactly what it saw and what was acknowledged.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from collections.abc import AsyncIterator, Mapping

import grpc
from pulse.v1 import broker_pb2, broker_pb2_grpc, model_pb2, pubsub_pb2, pubsub_pb2_grpc

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult

DEFAULT_ADDRESS = os.environ.get("PULSE_ADDR", "127.0.0.1:9090")
REQUEST_TIMEOUT_SECONDS = 10.0


class PulseError(Exception):
    """Raised when a Pulse gRPC call cannot be completed."""


def _address(config: Mapping[str, object]) -> str:
    """Resolve the Pulse broker address from node configuration."""
    raw = config.get("address")
    if raw is None:
        return DEFAULT_ADDRESS
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    raise ValueError("config key 'address' must be a non-empty string")


def _string(config: Mapping[str, object], key: str) -> str:
    """Return a required, non-empty string configuration value."""
    raw = config.get(key)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    raise ValueError(f"config key {key!r} must be a non-empty string")


def _optional_string(config: Mapping[str, object], key: str) -> str | None:
    """Return an optional string configuration value (``None`` when absent)."""
    raw = config.get(key)
    if raw is None:
        return None
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    raise ValueError(f"config key {key!r} must be a non-empty string")


def _optional_int(config: Mapping[str, object], key: str) -> int | None:
    """Return an optional integer configuration value (``None`` when absent)."""
    raw = config.get(key)
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"config key {key!r} must be an integer")
    return raw


def _positive_int(config: Mapping[str, object], key: str, default: int) -> int:
    """Return an integer configuration value that is at least one."""
    raw = config.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"config key {key!r} must be an integer")
    if raw < 1:
        raise ValueError(f"config key {key!r} must be >= 1")
    return raw


def _positive_number(config: Mapping[str, object], key: str, default: float) -> float:
    """Return a number configuration value that is greater than zero."""
    raw = config.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"config key {key!r} must be a number")
    value = float(raw)
    if value <= 0:
        raise ValueError(f"config key {key!r} must be > 0")
    return value


def _rpc_error(exc: grpc.aio.AioRpcError) -> str:
    code = exc.code()
    name = code.name if isinstance(code, grpc.StatusCode) else str(code)
    return f"pulse rpc failed ({name}): {exc.details()}"


def _channel(address: str) -> grpc.aio.Channel:
    return grpc.aio.insecure_channel(address)


async def _close_channel(channel: grpc.aio.Channel) -> None:
    """Close *channel* without letting cancellation leak the connection.

    This runs from a ``finally`` block that may itself execute while the node
    is being cancelled (a workflow cancel, or the executor's per-attempt
    timeout). A bare ``await channel.close()`` would then be cancelled
    immediately and abandon the socket and any in-flight streams, so the close
    is shielded: on cancellation it is left to finish in the background and
    the cancellation is re-raised unchanged.
    """
    closing = asyncio.ensure_future(channel.close())
    try:
        await asyncio.shield(closing)
    except asyncio.CancelledError:
        # Retrieve the eventual result so a background failure does not
        # surface as an "exception was never retrieved" warning.
        closing.add_done_callback(lambda task: task.exception() if not task.cancelled() else None)
        raise
    except Exception:  # pragma: no cover - close is best effort
        return


def _payload_bytes(payload: object) -> bytes:
    if payload is None:
        return b""
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _message_from_config(
    raw: Mapping[str, object],
    *,
    default_trace_id: str | None = None,
    default_correlation_id: str | None = None,
) -> model_pb2.Message:
    message = model_pb2.Message(payload=_payload_bytes(raw.get("payload")), headers={})
    event_id = _optional_string(raw, "event_id")
    if event_id is not None:
        message.event_id = event_id
    key = _optional_string(raw, "key")
    if key is not None:
        message.key = key
    headers = raw.get("headers")
    if headers is not None:
        if not isinstance(headers, Mapping) or any(
            not isinstance(value, str) for value in headers.values()
        ):
            raise ValueError("config key 'headers' must be an object of string values")
        message.headers.update(headers)
    content_type = _optional_string(raw, "content_type")
    if content_type is not None:
        message.content_type = content_type
    correlation_id = _optional_string(raw, "correlation_id")
    if correlation_id is None:
        correlation_id = default_correlation_id
    if correlation_id is not None:
        message.correlation_id = correlation_id
    trace_id = _optional_string(raw, "trace_id")
    if trace_id is None:
        trace_id = default_trace_id
    if trace_id is not None:
        message.trace_id = trace_id
    retry_count = _optional_int(raw, "retry_count")
    if retry_count is not None:
        message.retry_count = retry_count
    ttl_ms = _optional_int(raw, "ttl_ms")
    if ttl_ms is not None:
        message.ttl_ms = ttl_ms
    priority = _optional_int(raw, "priority")
    if priority is not None:
        message.priority = priority
    schema_version = _optional_int(raw, "schema_version")
    if schema_version is not None:
        message.schema_version = schema_version
    return message


def _message_list(raw: object) -> list[Mapping[str, object]]:
    if isinstance(raw, Mapping):
        return [dict(raw)]
    if isinstance(raw, list):
        if not raw:
            raise ValueError("config key 'messages' must not be empty")
        messages: list[Mapping[str, object]] = []
        for item in raw:
            if not isinstance(item, Mapping):
                raise ValueError("config key 'messages' entries must be objects")
            messages.append(dict(item))
        return messages
    raise ValueError("config key 'messages' must be a non-empty list of message objects")


def _topic_config(raw: object) -> model_pb2.TopicConfig:
    config = model_pb2.TopicConfig()
    if raw is None:
        return config
    if not isinstance(raw, Mapping):
        raise ValueError("config key 'config' must be an object")
    max_message_bytes = _optional_int(raw, "max_message_bytes")
    if max_message_bytes is not None:
        config.max_message_bytes = max_message_bytes
    retention_ms = _optional_int(raw, "retention_ms")
    if retention_ms is not None:
        config.retention_ms = retention_ms
    retention_bytes = _optional_int(raw, "retention_bytes")
    if retention_bytes is not None:
        config.retention_bytes = retention_bytes
    cleanup_policy = _optional_string(raw, "cleanup_policy")
    if cleanup_policy is not None:
        config.cleanup_policy = cleanup_policy
    replication_factor = _optional_int(raw, "replication_factor")
    if replication_factor is not None:
        config.replication_factor = replication_factor
    return config


def _topic_to_dict(topic: model_pb2.Topic) -> dict[str, object]:
    return {
        "name": topic.name,
        "partitions": topic.partitions,
        "config": {
            "max_message_bytes": topic.config.max_message_bytes,
            "retention_ms": topic.config.retention_ms,
            "retention_bytes": topic.config.retention_bytes,
            "cleanup_policy": topic.config.cleanup_policy,
            "replication_factor": topic.config.replication_factor,
        },
        "created_at_ms": topic.created_at_ms,
    }


def _record_to_dict(record: model_pb2.Record) -> dict[str, object]:
    message = record.message
    return {
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
        "timestamp_ms": record.timestamp_ms,
        "message": {
            "event_id": message.event_id,
            "key": message.key,
            "payload": message.payload.decode("utf-8", errors="replace"),
            "headers": dict(message.headers),
            "content_type": message.content_type,
            "correlation_id": message.correlation_id,
            "trace_id": message.trace_id,
            "retry_count": message.retry_count,
            "ttl_ms": message.ttl_ms,
            "priority": message.priority,
            "schema_version": message.schema_version,
        },
    }


async def _collect_records(
    stream: AsyncIterator[pubsub_pb2.SubscribeResponse],
    max_records: int,
    max_wait: float,
) -> list[dict[str, object]]:
    """Read up to *max_records* records, or until *max_wait* seconds elapse.

    Consumption is always bounded by both a record count and a wall-clock
    budget, so a ``follow`` subscription can never hold a node open forever.
    Elapsing the budget is not an error: whatever was collected is returned.
    """
    collected: list[dict[str, object]] = []
    try:
        async with asyncio.timeout(max_wait):
            async for response in stream:
                for record in response.records:
                    collected.append(_record_to_dict(record))
                    if len(collected) >= max_records:
                        break
                if len(collected) >= max_records:
                    break
    except TimeoutError:
        pass
    return collected


class BrokerInfoNode(BaseNode):
    """Returns the Pulse broker identity and lifecycle state."""

    manifest = NodeManifest(
        node_type="pulse.broker_info",
        display_name="Pulse Broker Info",
        description="Returns the Pulse broker's cluster identity, version, and state.",
        category="pulse",
        icon="info",
        version="1.0.0",
        output_keys=(
            "cluster_id",
            "broker_id",
            "node_id",
            "address",
            "state",
            "version",
            "started_at_ms",
            "topics",
        ),
        config_schema={
            "address": {
                "type": "string",
                "description": "Pulse gRPC address (defaults to $PULSE_ADDR or 127.0.0.1:9090).",
            },
        },
        # Reads broker identity; changes nothing.
        effect=NodeEffect.READ_ONLY,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            address = _address(context.config)
            channel = _channel(address)
            try:
                response = await broker_pb2_grpc.BrokerStub(channel).BrokerInfo(
                    broker_pb2.BrokerInfoRequest(), timeout=REQUEST_TIMEOUT_SECONDS
                )
            finally:
                await _close_channel(channel)
        except (ValueError, grpc.aio.AioRpcError) as exc:
            if isinstance(exc, grpc.aio.AioRpcError):
                return NodeResult.failure(_rpc_error(exc))
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "cluster_id": response.cluster_id,
                "broker_id": response.broker_id,
                "node_id": response.node_id,
                "address": response.address,
                "state": broker_pb2.BrokerState.Name(response.state),
                "version": response.version,
                "started_at_ms": response.started_at_ms,
                "topics": response.topics,
            }
        )


class CreateTopicNode(BaseNode):
    """Creates a topic on the Pulse broker."""

    manifest = NodeManifest(
        node_type="pulse.create_topic",
        display_name="Pulse Create Topic",
        description="Creates a topic on the Pulse broker.",
        category="pulse",
        icon="topic",
        version="1.0.0",
        output_keys=("name", "topic"),
        config_schema={
            "name": {"type": "string", "description": "The topic name."},
            "partitions": {
                "type": "integer",
                "description": "Number of partitions (Phase 1 brokers accept 1).",
            },
            "config": {
                "type": "object",
                "description": "Optional topic config: max_message_bytes, retention_ms, "
                "retention_bytes, cleanup_policy, replication_factor.",
            },
            "address": {
                "type": "string",
                "description": "Pulse gRPC address (defaults to $PULSE_ADDR or 127.0.0.1:9090).",
            },
        },
        # Creating an existing topic is a no-op.
        effect=NodeEffect.IDEMPOTENT,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            name = _string(context.config, "name")
            address = _address(context.config)
            partitions = _optional_int(context.config, "partitions") or 1
            if partitions < 1:
                return NodeResult.failure("config key 'partitions' must be >= 1")
            request = broker_pb2.CreateTopicRequest(
                name=name, partitions=partitions, config=_topic_config(context.config.get("config"))
            )
            channel = _channel(address)
            try:
                response = await broker_pb2_grpc.BrokerStub(channel).CreateTopic(
                    request, timeout=REQUEST_TIMEOUT_SECONDS
                )
            finally:
                await _close_channel(channel)
        except (ValueError, grpc.aio.AioRpcError) as exc:
            if isinstance(exc, grpc.aio.AioRpcError):
                return NodeResult.failure(_rpc_error(exc))
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {"name": response.topic.name, "topic": _topic_to_dict(response.topic)}
        )


class PublishNode(BaseNode):
    """Publishes a batch of messages to a Pulse topic."""

    manifest = NodeManifest(
        node_type="pulse.publish",
        display_name="Pulse Publish",
        description="Publishes a batch of messages to a Pulse topic and returns the "
        "assigned offsets.",
        category="pulse",
        icon="publish",
        version="1.0.0",
        output_keys=("topic", "partition", "offsets", "first_timestamp_ms"),
        config_schema={
            "topic": {"type": "string", "description": "The topic to publish to."},
            "partition": {
                "type": "integer",
                "description": "Partition to publish to (Phase 1 brokers use 0).",
            },
            "messages": {
                "type": "array",
                "description": "One message object, or a list of them. Message fields: "
                "payload (string/object/bytes), key, event_id, headers, content_type, "
                "correlation_id, trace_id, retry_count, ttl_ms, priority, schema_version. "
                "trace_id and correlation_id default to the FlowOS execution id.",
            },
            "address": {
                "type": "string",
                "description": "Pulse gRPC address (defaults to $PULSE_ADDR or 127.0.0.1:9090).",
            },
        },
        # Pulse does not deduplicate on event_id, so a repeat
        # appends the batch a second time. See the delivery-semantics section
        # of this module's docstring.
        effect=NodeEffect.UNSAFE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        raw_messages = context.config.get("messages")
        if raw_messages is None:
            return NodeResult.failure(
                "config key 'messages' must be a non-empty list of message objects"
            )
        try:
            topic = _string(context.config, "topic")
            messages_config = _message_list(raw_messages)
            address = _address(context.config)
            partition = _optional_int(context.config, "partition") or 0
            request = pubsub_pb2.PublishRequest(
                topic=topic,
                partition=partition,
                messages=[
                    # A message carries the distributed trace it was published
                    # under and the correlation id of the publishing node, so a
                    # consumer can tie a record back to the exact FlowOS run and
                    # node. These are different identifiers and are never
                    # substituted for one another.
                    _message_from_config(
                        message,
                        default_trace_id=context.trace_id,
                        default_correlation_id=context.correlation_id,
                    )
                    for message in messages_config
                ],
            )
            channel = _channel(address)
            try:
                response = await pubsub_pb2_grpc.PubSubStub(channel).Publish(
                    request, timeout=REQUEST_TIMEOUT_SECONDS
                )
            finally:
                await _close_channel(channel)
        except (ValueError, grpc.aio.AioRpcError) as exc:
            if isinstance(exc, grpc.aio.AioRpcError):
                return NodeResult.failure(_rpc_error(exc))
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "topic": response.topic,
                "partition": response.partition,
                "offsets": list(response.offsets),
                "first_timestamp_ms": response.first_timestamp_ms,
            }
        )


class ConsumeNode(BaseNode):
    """Consumes records from a Pulse topic."""

    manifest = NodeManifest(
        node_type="pulse.consume",
        display_name="Pulse Consume",
        description="Consumes records from a Pulse topic, either replaying the log from "
        "an offset or following live records up to a record/time budget. "
        "Delivery is at-least-once: treat records as idempotently processable.",
        category="pulse",
        icon="consume",
        version="1.0.0",
        output_keys=(
            "records",
            "count",
            "first_offset",
            "last_offset",
            "committed_offset",
        ),
        config_schema={
            "topic": {"type": "string", "description": "The topic to consume from."},
            "partition": {
                "type": "integer",
                "description": "Partition to consume from (Phase 1 brokers use 0).",
            },
            "consumer": {
                "type": "string",
                "description": "Optional consumer name; resumes from its stored cursor.",
            },
            "start_offset": {
                "type": "integer",
                "description": "Optional explicit offset to start from (overrides cursor).",
            },
            "follow": {
                "type": "boolean",
                "description": "Wait for new records (default false: replay then stop).",
            },
            "commit_offsets": {
                "type": "boolean",
                "description": "Ack the offset after the last consumed record so the "
                "consumer cursor advances (default true; requires 'consumer'). Set "
                "false to keep the cursor where it is and drive progress from "
                "'start_offset' instead, so a crash cannot skip unprocessed records.",
            },
            "max_records": {
                "type": "integer",
                "description": "Maximum records to return (default 100).",
            },
            "max_wait_seconds": {
                "type": "number",
                "description": "Maximum seconds to keep consuming (default 5).",
            },
            "address": {
                "type": "string",
                "description": "Pulse gRPC address (defaults to $PULSE_ADDR or 127.0.0.1:9090).",
            },
        },
        # Consuming commits the consumer cursor; repeating a
        # lost consume can skip or re-deliver records.
        effect=NodeEffect.UNSAFE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        follow = context.config.get("follow", False)
        if not isinstance(follow, bool):
            return NodeResult.failure("config key 'follow' must be a boolean")
        commit_offsets = context.config.get("commit_offsets", True)
        if not isinstance(commit_offsets, bool):
            return NodeResult.failure("config key 'commit_offsets' must be a boolean")
        try:
            topic = _string(context.config, "topic")
            address = _address(context.config)
            partition = _optional_int(context.config, "partition") or 0
            consumer = _optional_string(context.config, "consumer")
            start_offset = _optional_int(context.config, "start_offset")
            max_records = _positive_int(context.config, "max_records", 100)
            max_wait = _positive_number(context.config, "max_wait_seconds", 5.0)
            request = pubsub_pb2.SubscribeRequest(
                topic=topic,
                partition=partition,
                consumer=consumer or "",
                start_offset=start_offset,
                follow=follow,
            )
            committed_offset: int | None = None
            channel = _channel(address)
            try:
                stub = pubsub_pb2_grpc.PubSubStub(channel)
                # ``timeout=None`` because the read budget is enforced by
                # _collect_records; the stream is always cancelled explicitly
                # afterwards so a ``follow`` subscription cannot outlive the
                # node, whether it ended by record count, by time budget, or
                # by the executor cancelling the attempt.
                stream = stub.Subscribe(request, timeout=None)
                try:
                    records = await _collect_records(stream, max_records, max_wait)
                finally:
                    with contextlib.suppress(Exception):
                        stream.cancel()
                if consumer is not None and commit_offsets and records:
                    last_offset = records[-1]["offset"]
                    if not isinstance(last_offset, int):
                        raise ValueError("consumed record offset must be an integer")
                    ack = pubsub_pb2.AckRequest(
                        consumer=consumer,
                        topic=topic,
                        partition=partition,
                        offset=last_offset + 1,
                    )
                    await stub.Ack(ack, timeout=REQUEST_TIMEOUT_SECONDS)
                    committed_offset = last_offset + 1
            finally:
                await _close_channel(channel)
        except (ValueError, grpc.aio.AioRpcError) as exc:
            if isinstance(exc, grpc.aio.AioRpcError):
                return NodeResult.failure(_rpc_error(exc))
            return NodeResult.failure(str(exc))
        return NodeResult.success(
            {
                "records": records,
                "count": len(records),
                # The exact window this run observed, and how far the cursor
                # was actually advanced. A workflow that must reason about the
                # ack/checkpoint crash window needs all three.
                "first_offset": records[0]["offset"] if records else None,
                "last_offset": records[-1]["offset"] if records else None,
                "committed_offset": committed_offset,
            }
        )
