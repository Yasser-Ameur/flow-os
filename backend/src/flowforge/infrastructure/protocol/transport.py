"""Newline-delimited JSON transport for the plugin protocol.

The FlowForge plugin protocol exchanges JSON-RPC messages over a byte stream
(stdio, TCP, or Unix socket). :class:`MessageTransport` is the framing layer:
it writes one JSON object per line and reads frames back, enforcing the
:data:`~flowforge_contracts.protocol.MAX_MESSAGE_SIZE_BYTES` bound and
surfacing malformed or oversized frames as typed errors instead of crashing
the session.

The transport depends only on the contracts package and the ``asyncio``
streams it is handed; it knows nothing about plugin lifecycle or routing.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Mapping
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    import asyncio

from flowforge_contracts.protocol import MAX_MESSAGE_SIZE_BYTES


class TransportError(Exception):
    """Base class for transport-level protocol failures."""


class TransportDecodeError(TransportError):
    """A received frame was not valid JSON, or not a JSON object."""


class MessageTooLargeError(TransportError):
    """A frame exceeded the negotiated maximum message size."""


class ConnectionClosedError(TransportError):
    """The underlying stream reached EOF while a message was expected."""


class ByteWriter(Protocol):
    """Minimal byte-stream writer surface used by :class:`MessageTransport`.

    :class:`asyncio.StreamWriter` satisfies this structurally; tests provide
    an in-memory stand-in.
    """

    def write(self, data: bytes) -> None:
        """Queue *data* for transmission."""
        ...

    async def drain(self) -> None:
        """Flush queued writes to the underlying stream."""
        ...

    def close(self) -> None:
        """Close the stream; further writes are discarded."""
        ...

    def is_closing(self) -> bool:
        """Return whether the stream is closed or closing."""
        ...

    async def wait_closed(self) -> None:
        """Wait until the stream has fully closed."""
        ...


class MessageTransport:
    """Frames JSON messages over a byte stream.

    Args:
        reader: Stream to read incoming frames from. The reader must be
            created with ``limit >= max_message_size_bytes`` so oversized
            frames can be detected rather than tripping the stream's own
            line limit.
        writer: Stream to write outgoing frames to.
        max_message_size_bytes: Hard cap on a single frame; larger frames
            raise :class:`MessageTooLargeError`. Defaults to the protocol
            maximum.
        name: Optional human-readable label used in error messages.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: ByteWriter,
        *,
        max_message_size_bytes: int = MAX_MESSAGE_SIZE_BYTES,
        name: str = "",
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._max = max_message_size_bytes
        self._name = name

    @property
    def name(self) -> str:
        """The transport's human-readable label (may be empty)."""
        return self._name

    def is_closing(self) -> bool:
        """Return whether the underlying writer is closing."""
        return self._writer.is_closing()

    async def send(self, message: Mapping[str, object]) -> None:
        """Write *message* as a single newline-delimited JSON frame.

        Raises:
            MessageTooLargeError: If the serialized frame exceeds the size bound.
            TransportError: If the message cannot be serialized.
        """
        try:
            line = json.dumps(
                message,
                ensure_ascii=True,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise TransportError(f"cannot serialize message: {exc}") from exc
        if len(line) > self._max:
            raise MessageTooLargeError(f"outgoing message of {len(line)} bytes exceeds {self._max}")
        self._writer.write(line + b"\n")
        await self._writer.drain()

    async def recv(self) -> Mapping[str, object] | None:
        """Read the next frame, or ``None`` at end-of-stream.

        Raises:
            TransportDecodeError: If the frame is malformed JSON or not an object.
            MessageTooLargeError: If the frame exceeds the size bound.
        """
        line = await self._reader.readline()
        if line == b"":
            return None
        data = line.rstrip(b"\r\n")
        if not data:
            return await self.recv()
        if len(data) > self._max:
            raise MessageTooLargeError(f"incoming message of {len(data)} bytes exceeds {self._max}")
        try:
            decoded = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportDecodeError(f"invalid JSON frame: {exc}") from exc
        if not isinstance(decoded, Mapping):
            raise TransportDecodeError("frame must be a JSON object")
        return decoded

    async def aclose(self) -> None:
        """Close the writer and wait for the stream to wind down."""
        if not self._writer.is_closing():
            self._writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self._writer.wait_closed()
