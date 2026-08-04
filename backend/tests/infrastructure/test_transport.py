"""Tests for the newline-delimited JSON message transport."""

from __future__ import annotations

import asyncio
import json

import pytest

from flowforge.infrastructure.protocol.transport import (
    ByteWriter,
    ConnectionClosedError,
    MessageTooLargeError,
    MessageTransport,
    TransportDecodeError,
    TransportError,
)


class _MemoryWriter:
    """In-memory stand-in for ``asyncio.StreamWriter``."""

    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.drains = 0
        self._closed = False

    def write(self, data: bytes) -> None:
        self.chunks.append(data)

    async def drain(self) -> None:
        self.drains += 1

    def close(self) -> None:
        self._closed = True

    def is_closing(self) -> bool:
        return self._closed

    async def wait_closed(self) -> None:
        return None

    def payload(self) -> bytes:
        return b"".join(self.chunks)


def _satisfies_byte_writer(writer: _MemoryWriter) -> ByteWriter:
    assert isinstance(writer, _MemoryWriter)
    return writer  # type: ignore[return-value]


def _reader(*chunks: bytes, limit: int = 1024 * 1024) -> asyncio.StreamReader:
    reader = asyncio.StreamReader(limit=limit)
    for chunk in chunks:
        reader.feed_data(chunk)
    reader.feed_eof()
    return reader


def _memory_writer() -> _MemoryWriter:
    return _MemoryWriter()


async def test_round_trip_send_and_recv() -> None:
    writer = _memory_writer()
    outgoing = MessageTransport(_reader(), writer, name="out")
    incoming_reader = asyncio.StreamReader()
    incoming = MessageTransport(incoming_reader, _memory_writer(), name="in")

    message = {"jsonrpc": "2.0", "method": "initialize", "id": "1", "params": {"v": 1}}

    await outgoing.send(message)
    incoming_reader.feed_data(writer.payload())
    incoming_reader.feed_eof()

    received = await incoming.recv()
    assert received == message


async def test_send_writes_compact_sorted_single_line() -> None:
    writer = _memory_writer()
    transport = MessageTransport(_reader(), writer)
    message = {"b": 2, "a": 1}

    await transport.send(message)

    expected = json.dumps(message, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
    assert writer.payload() == expected.encode("utf-8") + b"\n"


async def test_multiple_messages_preserve_order() -> None:
    writer = _memory_writer()
    transport = MessageTransport(_reader(), writer)
    messages = [{"n": i} for i in range(3)]

    for message in messages:
        await transport.send(message)

    assert writer.payload() == b"".join(
        json.dumps(m, separators=(",", ":")).encode("utf-8") + b"\n" for m in messages
    )


async def test_recv_strips_windows_line_ending() -> None:
    transport = MessageTransport(_reader(b'{"a": 1}\r\n'), _memory_writer())
    assert await transport.recv() == {"a": 1}


async def test_recv_skips_blank_lines() -> None:
    transport = MessageTransport(_reader(b'\n\n{"a": 1}\n\n'), _memory_writer())
    assert await transport.recv() == {"a": 1}


async def test_recv_returns_none_at_end_of_stream() -> None:
    transport = MessageTransport(_reader(), _memory_writer())
    assert await transport.recv() is None


async def test_recv_partial_data_then_eof() -> None:
    reader = asyncio.StreamReader()
    reader.feed_data(b'{"a": 1}\n')
    transport = MessageTransport(reader, _memory_writer())
    reader.feed_eof()

    assert await transport.recv() == {"a": 1}
    assert await transport.recv() is None


async def test_recv_rejects_malformed_json() -> None:
    transport = MessageTransport(_reader(b"{not json}\n"), _memory_writer())
    with pytest.raises(TransportDecodeError, match="invalid JSON frame"):
        await transport.recv()


async def test_recv_rejects_invalid_utf8() -> None:
    transport = MessageTransport(_reader(b"\xff\xfe\x00\n"), _memory_writer())
    with pytest.raises(TransportDecodeError, match="invalid JSON frame"):
        await transport.recv()


async def test_recv_rejects_non_object_frame() -> None:
    transport = MessageTransport(_reader(b"[1, 2, 3]\n"), _memory_writer())
    with pytest.raises(TransportDecodeError, match="must be a JSON object"):
        await transport.recv()

    transport = MessageTransport(_reader(b'"just a string"\n'), _memory_writer())
    with pytest.raises(TransportDecodeError, match="must be a JSON object"):
        await transport.recv()


async def test_send_rejects_oversized_message() -> None:
    transport = MessageTransport(_reader(), _memory_writer(), max_message_size_bytes=16)
    with pytest.raises(MessageTooLargeError, match="exceeds"):
        await transport.send({"payload": "x" * 64})


async def test_recv_rejects_oversized_message() -> None:
    payload = json.dumps({"payload": "x" * 64}).encode("utf-8")
    transport = MessageTransport(
        _reader(payload + b"\n", limit=1024 * 1024), _memory_writer(), max_message_size_bytes=16
    )
    with pytest.raises(MessageTooLargeError, match="exceeds"):
        await transport.recv()


async def test_recv_uses_reader_limit_above_max() -> None:
    payload = json.dumps({"payload": "x" * 200}).encode("utf-8")
    transport = MessageTransport(
        _reader(payload + b"\n", limit=256), _memory_writer(), max_message_size_bytes=512
    )
    assert await transport.recv() is not None


async def test_send_rejects_non_serializable_message() -> None:
    transport = MessageTransport(_reader(), _memory_writer())
    with pytest.raises(TransportError, match="cannot serialize"):
        await transport.send({"bad": object()})


async def test_aclose_closes_writer() -> None:
    writer = _memory_writer()
    transport = MessageTransport(_reader(), writer)
    assert not transport.is_closing()
    await transport.aclose()
    assert writer.is_closing()
    assert transport.is_closing()


async def test_aclose_is_idempotent_when_already_closed() -> None:
    writer = _memory_writer()
    writer.close()
    transport = MessageTransport(_reader(), writer)
    await transport.aclose()
    assert writer.is_closing()


async def test_drain_called_per_send() -> None:
    writer = _memory_writer()
    transport = MessageTransport(_reader(), writer)
    await transport.send({"a": 1})
    await transport.send({"b": 2})
    assert writer.drains == 2


async def test_name_property() -> None:
    transport = MessageTransport(_reader(), _memory_writer(), name="plugin-1")
    assert transport.name == "plugin-1"
    assert MessageTransport(_reader(), _memory_writer()).name == ""


async def test_byte_writer_protocol_satisfied_by_stream_writer() -> None:
    """The structural Protocol accepts the real ``asyncio.StreamWriter``."""
    reader = asyncio.StreamReader()
    writer = _memory_writer()
    transport = MessageTransport(reader, _satisfies_byte_writer(writer))
    assert transport is not None


async def test_recv_errors_are_transport_errors() -> None:
    transport = MessageTransport(_reader(b"{bad\n"), _memory_writer())
    with pytest.raises(TransportError):
        await transport.recv()

    transport = MessageTransport(_reader(), _memory_writer(), max_message_size_bytes=8)
    with pytest.raises(TransportError):
        await transport.send({"payload": "x" * 64})


async def test_connection_closed_error_hierarchy() -> None:
    assert issubclass(ConnectionClosedError, TransportError)
    assert issubclass(TransportDecodeError, TransportError)
    assert issubclass(MessageTooLargeError, TransportError)
