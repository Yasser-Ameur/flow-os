"""Artifact descriptors used to exchange files with plugins and the store.

Nodes and plugins produce side effects: a summary file, a trained model, an
exported report. The platform should not sniff file contents to decide what to
do with them — instead plugins declare an :class:`Artifact` describing the
producer, kind, and MIME type, and the platform routes, stores, or serves it
accordingly.

This module defines the descriptor and its reference implementation. The
actual storage and retrieval adapters live in the host's infrastructure layer.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

from flowforge_contracts._wire import (
    as_int,
    as_str,
    bytes_from_wire,
    freeze_mapping,
    strenum_from_wire,
    to_wire,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

#: MIME type used for raw opaque payloads with no declared media type.
OCTET_STREAM_MIME = "application/octet-stream"


class ArtifactKind(StrEnum):
    """Logical kind of an artifact, independent of its concrete bytes."""

    RAW = "raw"
    JSON = "json"
    TEXT = "text"
    CSV = "csv"
    IMAGE = "image"
    AUDIO = "audio"
    VIDEO = "video"
    MODEL = "model"
    DOCUMENT = "document"
    ARCHIVE = "archive"


@dataclass(frozen=True, slots=True)
class Artifact:
    """Descriptor for a plugin-produced artifact.

    Attributes:
        name: Stable identifier for the artifact within its context.
        kind: Logical kind, used for routing and display decisions.
        mime_type: IANA media type, when known.
        size: Total size in bytes, when known.
        extension: File extension without the leading dot, when useful.
        producer_node: Node type key that produced the artifact.
        content: The artifact's bytes, when inlined in the protocol.
        content_ref: A host-side reference to stored content, as an
            alternative to ``content``.
        extra: Forward-compat fields published by newer plugin versions.
    """

    name: str
    kind: ArtifactKind = ArtifactKind.RAW
    mime_type: str = OCTET_STREAM_MIME
    size: int | None = None
    extension: str | None = None
    producer_node: str | None = None
    content: bytes | None = None
    content_ref: str | None = None
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("name must not be blank")
        if self.mime_type and "/" not in self.mime_type:
            raise ValueError(f"mime_type must contain '/', got {self.mime_type!r}")
        if self.content is not None and self.content_ref is not None:
            raise ValueError("content and content_ref are mutually exclusive")
        object.__setattr__(self, "extra", freeze_mapping(self.extra))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = dict(self.extra)
        data.update(
            {
                "name": self.name,
                "kind": self.kind.value,
                "mime_type": self.mime_type,
            }
        )
        if self.size is not None:
            data["size"] = self.size
        if self.extension is not None:
            data["extension"] = self.extension
        if self.producer_node is not None:
            data["producer_node"] = self.producer_node
        if self.content is not None:
            data["content"] = to_wire(self.content)
        if self.content_ref is not None:
            data["content_ref"] = self.content_ref
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> Artifact:
        """Build an artifact from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or is structurally
                invalid.
        """
        raw = dict(mapping)
        known = {
            "name",
            "kind",
            "mime_type",
            "size",
            "extension",
            "producer_node",
            "content",
            "content_ref",
        }
        extra = {key: value for key, value in raw.items() if key not in known}
        size = as_int(raw.get("size"), field="size")
        extension = as_str(raw.get("extension"), field="extension")
        producer_node = as_str(raw.get("producer_node"), field="producer_node")
        content_ref = as_str(raw.get("content_ref"), field="content_ref")
        content = bytes_from_wire(raw["content"]) if raw.get("content") is not None else None
        return cls(
            name=as_str(raw.get("name"), field="name") or "",
            kind=strenum_from_wire(ArtifactKind, raw.get("kind", ArtifactKind.RAW.value)),
            mime_type=as_str(raw.get("mime_type"), field="mime_type") or OCTET_STREAM_MIME,
            size=size,
            extension=extension,
            producer_node=producer_node,
            content=content,
            content_ref=content_ref,
            extra=extra,
        )
