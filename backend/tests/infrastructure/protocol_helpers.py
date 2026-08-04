"""Shared in-memory duplex helpers for protocol tests."""

from __future__ import annotations

import asyncio

from flowforge.infrastructure.protocol.transport import ByteWriter, MessageTransport


class _Pipe(ByteWriter):
    """Wires writes into a peer's ``StreamReader``."""

    def __init__(self, reader: asyncio.StreamReader) -> None:
        self._reader = reader
        self._buffer: list[bytes] = []
        self._closed = False

    def write(self, data: bytes) -> None:
        self._buffer.append(data)

    async def drain(self) -> None:
        data = b"".join(self._buffer)
        self._buffer.clear()
        if data:
            self._reader.feed_data(data)

    def close(self) -> None:
        self._closed = True
        if not self._reader.at_eof():
            self._reader.feed_eof()

    def is_closing(self) -> bool:
        return self._closed

    async def wait_closed(self) -> None:
        self.close()


def connect_pair() -> tuple[MessageTransport, MessageTransport]:
    """Return two transports whose writers feed the other's reader.

    ``send`` on the first transport is readable via ``recv`` on the second
    and vice versa, giving an in-memory duplex session.
    """
    left_reader = asyncio.StreamReader()
    right_reader = asyncio.StreamReader()
    left = MessageTransport(left_reader, _Pipe(right_reader), name="left")
    right = MessageTransport(right_reader, _Pipe(left_reader), name="right")
    return left, right
