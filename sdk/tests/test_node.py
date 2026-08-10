"""Tests for the flowforge-sdk node authoring primitives."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeManifest,
    NodeOutcome,
    NodeResult,
)


class EchoNode(BaseNode):
    manifest = NodeManifest(node_type="test.echo", display_name="Echo")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({**context.config, "attempt": context.attempt})


def _context(**overrides: object) -> NodeContext:
    values: dict[str, object] = {
        "workflow_id": uuid4(),
        "execution_id": uuid4(),
        "node_id": "n1",
        "node_name": "Echo",
        "attempt": 1,
    }
    values.update(overrides)
    return NodeContext(**values)


def test_manifest_defaults() -> None:
    manifest = NodeManifest(node_type="core.noop", display_name="Noop")
    assert manifest.description == ""
    assert manifest.category == "core"
    assert manifest.version == "1.0.0"
    assert manifest.input_keys == ()
    assert manifest.output_keys == ()
    assert manifest.config_schema == {}


@pytest.mark.parametrize(
    ("node_type", "display_name"),
    [("", "X"), ("   ", "X"), ("core.x", ""), ("core.x", "   ")],
)
def test_manifest_rejects_blank_fields(node_type: str, display_name: str) -> None:
    with pytest.raises(ValueError, match="blank"):
        NodeManifest(node_type=node_type, display_name=display_name)


def test_manifest_to_mapping() -> None:
    manifest = NodeManifest(
        node_type="mini.google.search",
        display_name="Search",
        description="Web search",
        category="data",
        icon="search",
        version="2.1.0",
        input_keys=("query",),
        output_keys=("result", "suggestions"),
        config_schema={"max_results": {"type": "integer"}},
    )
    assert manifest.to_mapping() == {
        "node_type": "mini.google.search",
        "display_name": "Search",
        "description": "Web search",
        "category": "data",
        "icon": "search",
        "version": "2.1.0",
        "input_keys": ["query"],
        "output_keys": ["result", "suggestions"],
        "config_schema": {"max_results": {"type": "integer"}},
        "required_credentials": [],
    }


def test_manifest_to_mapping_defaults() -> None:
    manifest = NodeManifest(node_type="core.noop", display_name="Noop")
    assert manifest.to_mapping() == {
        "node_type": "core.noop",
        "display_name": "Noop",
        "description": "",
        "category": "core",
        "icon": "",
        "version": "1.0.0",
        "input_keys": [],
        "output_keys": [],
        "config_schema": {},
        "required_credentials": [],
    }


def test_manifest_from_mapping_round_trip() -> None:
    manifest = NodeManifest(
        node_type="mini.google.search",
        display_name="Search",
        description="Web search",
        category="data",
        icon="search",
        version="2.1.0",
        input_keys=("query",),
        output_keys=("result",),
        config_schema={"max_results": {"type": "integer"}},
    )
    assert NodeManifest.from_mapping(manifest.to_mapping()) == manifest


def test_manifest_from_mapping_defaults() -> None:
    manifest = NodeManifest.from_mapping({"node_type": "a.b", "display_name": "B"})
    assert manifest.description == ""
    assert manifest.category == "core"
    assert manifest.icon == ""
    assert manifest.required_credentials == ()
    assert manifest.version == "1.0.0"
    assert manifest.input_keys == ()
    assert manifest.output_keys == ()
    assert manifest.config_schema == {}


def test_manifest_required_credentials_round_trip() -> None:
    manifest = NodeManifest(
        node_type="notifly.send",
        display_name="Send",
        required_credentials=(
            CredentialRequirementSpec(
                name="notifly.api_key",
                credential_type="api_key",
                purpose="NotiFly application API key",
                scopes=("value",),
            ),
        ),
    )
    restored = NodeManifest.from_mapping(manifest.to_mapping())
    assert restored == manifest


def test_manifest_from_mapping_rejects_malformed_credentials() -> None:
    with pytest.raises(ValueError, match="must be an object"):
        NodeManifest.from_mapping(
            {"node_type": "a.b", "display_name": "B", "required_credentials": ["nope"]}
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("node_type", 42),
        ("display_name", 42),
        ("input_keys", "query"),
        ("output_keys", "result"),
        ("config_schema", ["a"]),
    ],
)
def test_manifest_from_mapping_rejects_wrong_types(field: str, value: object) -> None:
    mapping = {"node_type": "a.b", "display_name": "B", field: value}
    with pytest.raises(ValueError, match=field):
        NodeManifest.from_mapping(mapping)


def test_manifest_from_mapping_rejects_blank() -> None:
    with pytest.raises(ValueError, match="blank"):
        NodeManifest.from_mapping({"display_name": "B"})


def test_result_success() -> None:
    result = NodeResult.success({"a": 1})
    assert result.succeeded
    assert result.error is None
    assert dict(result.outputs) == {"a": 1}


def test_result_failure() -> None:
    result = NodeResult.failure("boom")
    assert not result.succeeded
    assert result.error == "boom"
    assert result.outputs == {}


def test_result_outputs_are_read_only() -> None:
    result = NodeResult.success({"a": 1})
    with pytest.raises(TypeError):
        result.outputs["b"] = 2  # type: ignore[index]
    assert dict(result.outputs) == {"a": 1}


def test_context_attempt_validation() -> None:
    with pytest.raises(ValueError, match="attempt"):
        _context(attempt=0)


def test_context_views_are_read_only() -> None:
    context = _context(config={"x": 1}, inputs={"y": 2}, workflow_inputs={"z": 3})
    with pytest.raises(TypeError):
        context.config["z"] = 3  # type: ignore[index]
    with pytest.raises(TypeError):
        context.inputs["w"] = 4  # type: ignore[index]
    with pytest.raises(TypeError):
        context.workflow_inputs["w"] = 5  # type: ignore[index]
    assert dict(context.config) == {"x": 1}
    assert dict(context.inputs) == {"y": 2}
    assert dict(context.workflow_inputs) == {"z": 3}


def test_context_defaults() -> None:
    context = _context()
    assert context.config == {}
    assert context.inputs == {}
    assert context.workflow_inputs == {}


def test_base_node_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError, match="abstract"):
        BaseNode()  # type: ignore[abstract]


def test_subclass_requires_manifest() -> None:
    with pytest.raises(TypeError, match="NodeManifest"):

        class MissingManifest(BaseNode):
            async def run(self, context: NodeContext) -> NodeResult:
                return NodeResult.success()


def test_subclass_requires_manifest_not_inherited() -> None:
    with pytest.raises(TypeError, match="NodeManifest"):

        class InheritsManifest(EchoNode):
            pass


async def test_node_run_round_trip() -> None:
    node = EchoNode()
    result = await node.run(_context(config={"greeting": "hi"}, attempt=2))
    assert result.succeeded
    assert result.outputs["greeting"] == "hi"
    assert result.outputs["attempt"] == 2


def test_outcome_enum_values() -> None:
    assert NodeOutcome.SUCCEEDED.value == "succeeded"
    assert NodeOutcome.FAILED.value == "failed"
