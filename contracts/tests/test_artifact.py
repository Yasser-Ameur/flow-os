"""Tests for artifact descriptors."""

from __future__ import annotations

import pytest

from flowforge_contracts.artifact import OCTET_STREAM_MIME, Artifact, ArtifactKind


class TestArtifact:
    def test_defaults(self) -> None:
        artifact = Artifact(name="f")
        assert artifact.kind is ArtifactKind.RAW
        assert artifact.mime_type == OCTET_STREAM_MIME
        assert artifact.size is None
        assert artifact.extension is None
        assert artifact.producer_node is None
        assert artifact.content is None
        assert artifact.content_ref is None

    def test_blank_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="name"):
            Artifact(name="")

    def test_invalid_mime_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="mime_type"):
            Artifact(name="f", mime_type="not-a-mime")

    def test_content_and_content_ref_mutually_exclusive(self) -> None:
        with pytest.raises(ValueError, match="mutually exclusive"):
            Artifact(name="f", content=b"x", content_ref="ref")

    def test_round_trip_with_content(self) -> None:
        artifact = Artifact(
            name="out.csv",
            kind=ArtifactKind.CSV,
            mime_type="text/csv",
            size=5,
            extension="csv",
            producer_node="mini.google.export",
            content=b"a,b\n",
            extra={"compressed": False},
        )
        restored = Artifact.from_mapping(artifact.to_mapping())
        assert restored == artifact
        assert restored.content == b"a,b\n"
        assert restored.extra == {"compressed": False}

    def test_round_trip_with_content_ref(self) -> None:
        artifact = Artifact(name="out.csv", content_ref="store://e1/out.csv")
        restored = Artifact.from_mapping(artifact.to_mapping())
        assert restored.content_ref == "store://e1/out.csv"
        assert restored.content is None

    def test_round_trip_minimal(self) -> None:
        artifact = Artifact(name="f")
        assert Artifact.from_mapping(artifact.to_mapping()) == artifact

    def test_known_fields_win_over_extra(self) -> None:
        artifact = Artifact(name="f")
        mapping = dict(artifact.to_mapping())
        mapping["name"] = "renamed"
        restored = Artifact.from_mapping(mapping)
        assert restored.name == "renamed"

    def test_from_mapping_rejects_bad_kind(self) -> None:
        mapping = Artifact(name="f").to_mapping()
        mapping["kind"] = "binary"
        with pytest.raises(ValueError, match="ArtifactKind"):
            Artifact.from_mapping(mapping)

    def test_to_mapping_omits_optional_fields(self) -> None:
        mapping = Artifact(name="f").to_mapping()
        assert mapping == {"name": "f", "kind": "raw", "mime_type": OCTET_STREAM_MIME}
