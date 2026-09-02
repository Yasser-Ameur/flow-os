"""Deployment-time semantic validation for workflow definitions."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING

from flowforge.application.compiler import compile_workflow
from flowforge.application.expressions import ExpressionError, validate_expression
from flowforge.domain.errors import IssueCode, IssueSeverity, ValidationIssue

if TYPE_CHECKING:
    from flowforge.application.ports import NodeRegistry
    from flowforge.domain.ids import NodeId
    from flowforge.domain.workflow import Node, Workflow
    from flowforge_sdk import NodeManifest


class WorkflowSemanticValidator:
    """Validate a structurally sound workflow against deployment contracts."""

    def __init__(self, registry: NodeRegistry) -> None:
        self._registry = registry

    def validate(self, workflow: Workflow) -> tuple[ValidationIssue, ...]:
        """Return registry, expression, port, and compilation issues."""
        issues: list[ValidationIssue] = []
        manifests = self._resolve_manifests(workflow, issues)
        for node in workflow.nodes.values():
            manifest = manifests.get(node.id)
            if manifest is None:
                continue
            issues.extend(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.INVALID_NODE_CONFIG,
                    f"node {node.id} config: {message}",
                    node_id=node.id,
                )
                for message in _config_errors(node.config, manifest.config_schema)
            )
            if node.node_type == "core.workflow.call" and _calls_self(node, workflow):
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.INVALID_NODE_CONFIG,
                        f"node {node.id} config: workflow_id must not be this workflow's own id "
                        "(direct self-calls are refused; deeper cycles are stopped by the "
                        "sub-workflow depth limit at run time)",
                        node_id=node.id,
                    )
                )
        for edge in workflow.edges:
            if edge.condition is not None and edge.condition.strip():
                try:
                    validate_expression(_condition_expression(edge.condition))
                except ExpressionError as exc:
                    issues.append(
                        ValidationIssue(
                            IssueSeverity.ERROR,
                            IssueCode.INVALID_CONDITION,
                            f"invalid condition on edge {edge.id}: {exc}",
                            edge_id=edge.id,
                        )
                    )
            source = manifests.get(edge.source)
            if (
                source is not None
                and edge.data_key is not None
                and not _declares_key(source, edge.data_key, output=True)
            ):
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.INVALID_DATA_KEY,
                        f"node {edge.source} does not declare output key {edge.data_key!r}",
                        node_id=edge.source,
                        edge_id=edge.id,
                    )
                )
            target = manifests.get(edge.target)
            if (
                target is not None
                and edge.input_key is not None
                and not _declares_key(target, edge.input_key, output=False)
            ):
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.INVALID_INPUT_KEY,
                        f"node {edge.target} does not declare input key {edge.input_key!r}",
                        node_id=edge.target,
                        edge_id=edge.id,
                    )
                )
        try:
            compile_workflow(workflow)
        except ValueError as exc:
            message = str(exc)
            issues.append(
                ValidationIssue(
                    IssueSeverity.ERROR,
                    IssueCode.OVERLAPPING_LOOP if "overlap" in message else IssueCode.INVALID_LOOP,
                    message,
                )
            )
        return tuple(issues)

    def _resolve_manifests(
        self,
        workflow: Workflow,
        issues: list[ValidationIssue],
    ) -> dict[NodeId, NodeManifest]:
        manifests: dict[NodeId, NodeManifest] = {}
        for node in workflow.nodes.values():
            try:
                runner = self._registry.get(node.node_type)
            except KeyError:
                issues.append(
                    ValidationIssue(
                        IssueSeverity.ERROR,
                        IssueCode.UNKNOWN_NODE_TYPE,
                        f"node type {node.node_type!r} is not registered",
                        node_id=node.id,
                    )
                )
            else:
                manifests[node.id] = runner.manifest
        return manifests


def _calls_self(node: Node, workflow: Workflow) -> bool:
    """Return whether a ``core.workflow.call`` node's ``workflow_id`` names its own workflow."""
    workflow_id = node.config.get("workflow_id")
    return isinstance(workflow_id, str) and workflow_id.strip() == str(workflow.id)


def _condition_expression(condition: str) -> str:
    text = condition.strip()
    if text.startswith("{{") and text.endswith("}}"):
        return text[2:-2].strip()
    return text


def _declares_key(manifest: NodeManifest | None, key: str, *, output: bool) -> bool:
    if manifest is None or not key.strip():
        return False
    declared = manifest.output_keys if output else manifest.input_keys
    return not declared or "*" in declared or key in declared


def _config_errors(config: Mapping[str, object], schema: Mapping[str, object]) -> tuple[str, ...]:
    if not schema:
        return ()
    if "properties" in schema or schema.get("type") == "object":
        return tuple(_schema_errors(config, schema, path="config"))
    errors: list[str] = []
    for key, raw_schema in schema.items():
        if not isinstance(raw_schema, Mapping):
            continue
        if raw_schema.get("required") is True and key not in config:
            errors.append(f"missing required key {key!r}")
        if key in config:
            errors.extend(_schema_errors(config[key], raw_schema, path=key))
    return tuple(errors)


def _schema_errors(value: object, schema: Mapping[str, object], *, path: str) -> list[str]:
    errors: list[str] = []
    alternatives = schema.get("anyOf")
    if isinstance(alternatives, Sequence) and not isinstance(alternatives, (str, bytes)):
        if any(
            isinstance(option, Mapping) and not _schema_errors(value, option, path=path)
            for option in alternatives
        ):
            return []
        return [f"{path} does not match any allowed schema"]

    expected = schema.get("type")
    if expected is not None and not _matches_type(value, expected):
        return [f"{path} must be {_type_label(expected)}, got {type(value).__name__}"]
    enum = schema.get("enum")
    if isinstance(enum, Sequence) and not isinstance(enum, (str, bytes)) and value not in enum:
        errors.append(f"{path} must be one of {list(enum)!r}")
    if "const" in schema and value != schema["const"]:
        errors.append(f"{path} must equal {schema['const']!r}")

    if isinstance(value, str):
        minimum = schema.get("minLength")
        maximum = schema.get("maxLength")
        pattern = schema.get("pattern")
        if isinstance(minimum, int) and len(value) < minimum:
            errors.append(f"{path} must contain at least {minimum} characters")
        if isinstance(maximum, int) and len(value) > maximum:
            errors.append(f"{path} must contain at most {maximum} characters")
        if isinstance(pattern, str) and re.search(pattern, value) is None:
            errors.append(f"{path} must match pattern {pattern!r}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        minimum = schema.get("minimum")
        maximum = schema.get("maximum")
        if isinstance(minimum, (int, float)) and value < minimum:
            errors.append(f"{path} must be >= {minimum}")
        if isinstance(maximum, (int, float)) and value > maximum:
            errors.append(f"{path} must be <= {maximum}")
    if isinstance(value, Mapping):
        properties = schema.get("properties")
        property_map = properties if isinstance(properties, Mapping) else {}
        required = schema.get("required")
        if isinstance(required, Sequence) and not isinstance(required, (str, bytes)):
            errors.extend(
                f"{path} is missing required key {key!r}"
                for key in required
                if isinstance(key, str) and key not in value
            )
        for key, item in value.items():
            child = property_map.get(key)
            if isinstance(child, Mapping):
                errors.extend(_schema_errors(item, child, path=f"{path}.{key}"))
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path} contains unknown key {key!r}")
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        items = schema.get("items")
        if isinstance(items, Mapping):
            for index, item in enumerate(value):
                errors.extend(_schema_errors(item, items, path=f"{path}[{index}]"))
    return errors


def _matches_type(value: object, expected: object) -> bool:
    types = expected if isinstance(expected, list) else [expected]
    return any(_matches_single_type(value, item) for item in types)


def _matches_single_type(value: object, expected: object) -> bool:
    if not isinstance(expected, str):
        return True
    return {
        "null": value is None,
        "boolean": isinstance(value, bool),
        "integer": isinstance(value, int) and not isinstance(value, bool),
        "number": isinstance(value, (int, float)) and not isinstance(value, bool),
        "string": isinstance(value, str),
        "array": isinstance(value, list),
        "object": isinstance(value, Mapping),
    }.get(expected, True)


def _type_label(expected: object) -> str:
    if isinstance(expected, list):
        return " or ".join(str(item) for item in expected)
    return str(expected)
