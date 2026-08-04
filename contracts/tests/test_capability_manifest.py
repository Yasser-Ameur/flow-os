"""Tests for capability manifests and node contracts."""

from __future__ import annotations

import pytest

from flowforge_contracts.capability import (
    CapabilityManifest,
    CredentialRequirement,
    NodeContract,
    RuntimeKind,
)


def _node(node_type: str = "mini.google.search", **kwargs: object) -> NodeContract:
    return NodeContract(node_type=node_type, display_name="Search", **kwargs)


def _manifest(nodes: tuple[NodeContract, ...] = (_node(),), **kwargs: object) -> CapabilityManifest:
    return CapabilityManifest(
        id="mini.google",
        namespace="mini.google",
        display_name="Google",
        version="1.2.0",
        nodes=nodes,
        **kwargs,
    )


class TestCredentialRequirement:
    def test_defaults(self) -> None:
        req = CredentialRequirement(name="api_key", credential_type="api_key")
        assert req.purpose == ""
        assert req.scopes == ()
        assert req.optional is False

    def test_blank_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="name"):
            CredentialRequirement(name="", credential_type="api_key")

    def test_blank_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="credential_type"):
            CredentialRequirement(name="api_key", credential_type="")

    def test_scopes_coerced_to_tuple(self) -> None:
        req = CredentialRequirement(name="k", credential_type="t", scopes=["a", "b"])
        assert req.scopes == ("a", "b")

    def test_round_trip(self) -> None:
        req = CredentialRequirement(
            name="k", credential_type="api_key", purpose="why", scopes=("a",), optional=True
        )
        assert CredentialRequirement.from_mapping(req.to_mapping()) == req

    def test_from_mapping_rejects_non_optional_type(self) -> None:
        with pytest.raises(ValueError, match="boolean"):
            CredentialRequirement.from_mapping(
                {"name": "k", "credential_type": "t", "optional": "yes"}
            )

    def test_from_mapping_defaults(self) -> None:
        req = CredentialRequirement.from_mapping({"name": "k", "credential_type": "t"})
        assert req.purpose == ""
        assert req.scopes == ()
        assert req.optional is False


class TestNodeContract:
    def test_defaults(self) -> None:
        node = NodeContract(node_type="a.b", display_name="B")
        assert node.schema_version == 1
        assert node.capability is None
        assert node.input_schema is None
        assert node.defaults == {}
        assert node.examples == ()
        assert node.required_credentials == ()

    def test_blank_node_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="node_type"):
            NodeContract(node_type="", display_name="B")

    def test_blank_display_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="display_name"):
            NodeContract(node_type="a.b", display_name="")

    def test_blank_version_rejected(self) -> None:
        with pytest.raises(ValueError, match="version"):
            NodeContract(node_type="a.b", display_name="B", version="")

    def test_schema_version_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="schema_version"):
            NodeContract(node_type="a.b", display_name="B", schema_version=0)

    def test_schemas_frozen(self) -> None:
        node = NodeContract(node_type="a.b", display_name="B", input_schema={"type": "object"})
        with pytest.raises(TypeError):
            node.input_schema["type"] = "array"  # type: ignore[index]

    def test_round_trip_with_extra(self) -> None:
        node = _node(
            capability="search",
            input_schema={"type": "object"},
            defaults={"retries": 1},
            examples=[{"query": "x"}],
            required_credentials=(CredentialRequirement(name="key", credential_type="api_key"),),
            extra={"future_field": True},
        )
        restored = NodeContract.from_mapping(node.to_mapping())
        assert restored == node
        assert restored.extra == {"future_field": True}

    def test_round_trip_sans_optional_fields(self) -> None:
        node = NodeContract(node_type="a.b", display_name="B")
        assert NodeContract.from_mapping(node.to_mapping()) == node

    def test_round_trip_coerces_examples_and_credentials(self) -> None:
        mapping = {
            "node_type": "a.b",
            "display_name": "B",
            "examples": [{"query": "x"}],
            "required_credentials": [{"name": "k", "credential_type": "t"}],
        }
        node = NodeContract.from_mapping(mapping)
        assert node.examples == ({"query": "x"},)
        assert node.required_credentials[0].name == "k"

    def test_known_fields_win_over_extra(self) -> None:
        node = NodeContract(node_type="a.b", display_name="B")
        mapping = dict(node.to_mapping())
        mapping["node_type"] = "overridden"
        mapping["display_name"] = "Overridden"
        restored = NodeContract.from_mapping(mapping)
        assert restored.node_type == "overridden"
        assert restored.display_name == "Overridden"


class TestCapabilityManifest:
    def test_blank_id_rejected(self) -> None:
        with pytest.raises(ValueError, match="id"):
            CapabilityManifest(
                id="", namespace="ns", display_name="N", version="1.0.0", nodes=(_node(),)
            )

    def test_blank_namespace_rejected(self) -> None:
        with pytest.raises(ValueError, match="namespace"):
            CapabilityManifest(
                id="ns.x", namespace="", display_name="N", version="1.0.0", nodes=(_node(),)
            )

    def test_blank_display_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="display_name"):
            CapabilityManifest(
                id="ns.x", namespace="ns", display_name="", version="1.0.0", nodes=(_node(),)
            )

    def test_blank_version_rejected(self) -> None:
        with pytest.raises(ValueError, match="version"):
            CapabilityManifest(
                id="ns.x", namespace="ns", display_name="N", version="", nodes=(_node(),)
            )

    def test_blank_min_protocol_rejected(self) -> None:
        with pytest.raises(ValueError, match="min_protocol_version"):
            CapabilityManifest(
                id="ns.x",
                namespace="ns",
                display_name="N",
                version="1.0.0",
                min_protocol_version="",
                nodes=(_node(),),
            )

    def test_duplicate_node_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="duplicate node_type"):
            CapabilityManifest(
                id="mini.google",
                namespace="mini.google",
                display_name="Google",
                version="1.0.0",
                nodes=(_node(), _node()),
            )

    def test_runtime_defaults_to_in_process(self) -> None:
        assert _manifest().supported_runtime is RuntimeKind.IN_PROCESS

    def test_min_protocol_default(self) -> None:
        assert _manifest().min_protocol_version == "1.0"

    def test_round_trip_with_extra(self) -> None:
        manifest = _manifest(
            tags=("search",),
            categories=("data",),
            supported_runtime=RuntimeKind.PROCESS,
            compatibility={"os": "windows"},
            extra={"roadmap": "v2"},
        )
        restored = CapabilityManifest.from_mapping(manifest.to_mapping())
        assert restored == manifest
        assert restored.extra == {"roadmap": "v2"}
        assert restored.supported_runtime is RuntimeKind.PROCESS

    def test_round_trip_nodes(self) -> None:
        manifest = _manifest(nodes=(_node(), _node(node_type="mini.google.suggest")))
        restored = CapabilityManifest.from_mapping(manifest.to_mapping())
        assert restored.nodes[1].node_type == "mini.google.suggest"

    def test_round_trip_invalid_runtime_rejected(self) -> None:
        mapping = _manifest().to_mapping()
        mapping["supported_runtime"] = "not_a_runtime"
        with pytest.raises(ValueError, match="RuntimeKind"):
            CapabilityManifest.from_mapping(mapping)

    def test_from_mapping_coerces_tags_and_categories(self) -> None:
        mapping = _manifest().to_mapping()
        mapping["tags"] = ["a", "b"]
        mapping["categories"] = ["c"]
        manifest = CapabilityManifest.from_mapping(mapping)
        assert manifest.tags == ("a", "b")
        assert manifest.categories == ("c",)

    def test_known_fields_win_over_extra(self) -> None:
        manifest = _manifest()
        mapping = dict(manifest.to_mapping())
        mapping["version"] = "9.9.9"
        mapping["id"] = "mini.override"
        restored = CapabilityManifest.from_mapping(mapping)
        assert restored.version == "9.9.9"
        assert restored.id == "mini.override"
