"""Tests for manifest validation and translation to domain identity."""

from __future__ import annotations

import pytest

from flowforge.application.contracts import (
    ContractViolation,
    ManifestValidationError,
    manifest_to_identity,
    validate_manifest,
)
from flowforge_contracts.capability import CapabilityManifest, NodeContract


def _node(node_type: str = "mini.google.search") -> NodeContract:
    return NodeContract(node_type=node_type, display_name="Search")


def _manifest(
    *,
    manifest_id: str = "mini.google",
    namespace: str = "mini.google",
    version: str = "1.2.0",
    nodes: tuple[NodeContract, ...] = (_node(),),
    **kwargs: object,
) -> CapabilityManifest:
    return CapabilityManifest(
        id=manifest_id,
        namespace=namespace,
        display_name="Google",
        version=version,
        nodes=nodes,
        **kwargs,
    )


class TestValidateManifest:
    def test_valid_manifest_has_no_violations(self) -> None:
        assert validate_manifest(_manifest()) == ()

    def test_id_not_prefixed_by_namespace(self) -> None:
        violations = validate_manifest(_manifest(manifest_id="other.google"))
        assert any("must start with namespace" in v.message for v in violations)

    def test_missing_nodes(self) -> None:
        violations = validate_manifest(_manifest(nodes=()))
        assert any(v.field == "nodes" for v in violations)

    def test_node_type_not_prefixed_by_namespace(self) -> None:
        violations = validate_manifest(_manifest(nodes=(_node(node_type="other.search"),)))
        assert any("must start with namespace" in v.message for v in violations)

    def test_violations_reported_in_stable_order(self) -> None:
        violations = validate_manifest(
            _manifest(manifest_id="other.google", nodes=(_node(node_type="other.search"),))
        )
        assert [v.field for v in violations] == ["id", "nodes[0].node_type"]


class TestManifestToIdentity:
    def test_translates_valid_manifest(self) -> None:
        manifest = _manifest(tags=("search",), categories=("data",), extra={"roadmap": "v2"})
        identity = manifest_to_identity(manifest)
        assert identity.id == "mini.google"
        assert identity.namespace == "mini.google"
        assert identity.display_name == "Google"
        assert identity.version == "1.2.0"
        assert identity.node_types == frozenset({"mini.google.search"})
        assert identity.tags == frozenset({"search"})
        assert identity.categories == frozenset({"data"})
        assert identity.min_protocol_version == "1.0"
        assert identity.extra == {"roadmap": "v2"}

    def test_drops_wire_specific_fields(self) -> None:
        identity = manifest_to_identity(_manifest())
        assert not hasattr(identity, "schema_version")
        assert not hasattr(identity, "icon")
        assert not hasattr(identity, "supported_runtime")
        assert not hasattr(identity, "compatibility")

    def test_collects_all_node_types(self) -> None:
        manifest = _manifest(
            nodes=(_node(), _node(node_type="mini.google.suggest")),
        )
        identity = manifest_to_identity(manifest)
        assert identity.node_types == frozenset({"mini.google.search", "mini.google.suggest"})

    def test_invalid_manifest_raises(self) -> None:
        manifest = _manifest(nodes=())
        with pytest.raises(ManifestValidationError) as excinfo:
            manifest_to_identity(manifest)
        assert excinfo.value.violations
        assert "manifest validation failed" in str(excinfo.value)

    def test_violations_tuple_accessible(self) -> None:
        violation = ContractViolation("nodes", "must declare at least one node")
        assert violation.field == "nodes"
        assert violation.message == "must declare at least one node"
