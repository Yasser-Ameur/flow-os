"""Tests for the deployment-time workflow semantic validator's helpers."""

from __future__ import annotations

from flowforge.application.workflow_validation import (
    _condition_expression,
    _config_errors,
    _declares_key,
    _matches_single_type,
    _schema_errors,
    _type_label,
)
from flowforge_sdk import NodeManifest


def _manifest(**kwargs: object) -> NodeManifest:
    return NodeManifest(node_type="t", display_name="T", **kwargs)  # type: ignore[arg-type]


# --- _condition_expression ---------------------------------------------------


def test_condition_expression_strips_double_brace_wrapper() -> None:
    assert _condition_expression("{{ input.ok }}") == "input.ok"


def test_condition_expression_passes_through_bare_expression() -> None:
    assert _condition_expression("input.ok") == "input.ok"


# --- _declares_key ------------------------------------------------------------


def test_declares_key_rejects_blank_key() -> None:
    manifest = _manifest(output_keys=("body",))
    assert _declares_key(manifest, "  ", output=True) is False


def test_declares_key_accepts_declared_output() -> None:
    manifest = _manifest(output_keys=("body",))
    assert _declares_key(manifest, "body", output=True) is True


# --- _config_errors: legacy per-key schema shape ------------------------------


def test_config_errors_object_schema_delegates_to_schema_errors() -> None:
    schema = {"type": "object", "properties": {"name": {"type": "string"}}}
    errors = _config_errors({"name": 5}, schema)
    assert any("must be" in error for error in errors)


def test_config_errors_legacy_shape_skips_non_mapping_field_schema() -> None:
    schema = {"weird": "not-a-mapping"}
    assert _config_errors({}, schema) == ()


def test_config_errors_legacy_shape_reports_missing_required_key() -> None:
    schema = {"name": {"required": True, "type": "string"}}
    errors = _config_errors({}, schema)
    assert errors == ("missing required key 'name'",)


# --- _schema_errors: anyOf ------------------------------------------------------


def test_schema_errors_anyof_passes_when_one_alternative_matches() -> None:
    schema = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
    assert _schema_errors(5, schema, path="config") == []


def test_schema_errors_anyof_fails_when_no_alternative_matches() -> None:
    schema = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
    errors = _schema_errors(1.5, schema, path="config")
    assert errors == ["config does not match any allowed schema"]


# --- _schema_errors: enum / const ----------------------------------------------


def test_schema_errors_enum_mismatch() -> None:
    errors = _schema_errors("c", {"enum": ["a", "b"]}, path="config.choice")
    assert errors == ["config.choice must be one of ['a', 'b']"]


def test_schema_errors_const_mismatch() -> None:
    errors = _schema_errors("b", {"const": "a"}, path="config.mode")
    assert errors == ["config.mode must equal 'a'"]


# --- _schema_errors: string length / pattern -----------------------------------


def test_schema_errors_string_min_length() -> None:
    errors = _schema_errors("ab", {"minLength": 3}, path="config.name")
    assert errors == ["config.name must contain at least 3 characters"]


def test_schema_errors_string_max_length() -> None:
    errors = _schema_errors("abcdef", {"maxLength": 3}, path="config.name")
    assert errors == ["config.name must contain at most 3 characters"]


def test_schema_errors_string_pattern_mismatch() -> None:
    pattern = r"^\d+$"
    errors = _schema_errors("abc", {"pattern": pattern}, path="config.code")
    assert errors == [f"config.code must match pattern {pattern!r}"]


# --- _schema_errors: numeric bounds ---------------------------------------------


def test_schema_errors_number_minimum() -> None:
    errors = _schema_errors(1, {"minimum": 5}, path="config.count")
    assert errors == ["config.count must be >= 5"]


def test_schema_errors_number_maximum() -> None:
    errors = _schema_errors(10, {"maximum": 5}, path="config.count")
    assert errors == ["config.count must be <= 5"]


# --- _schema_errors: object additionalProperties -------------------------------


def test_schema_errors_object_rejects_unknown_key() -> None:
    schema = {"properties": {"a": {"type": "string"}}, "additionalProperties": False}
    errors = _schema_errors({"a": "x", "extra": 1}, schema, path="config")
    assert errors == ["config contains unknown key 'extra'"]


# --- _matches_single_type / _type_label ----------------------------------------


def test_matches_single_type_accepts_non_string_schema_type() -> None:
    assert _matches_single_type("anything", 5) is True


def test_type_label_joins_multiple_types_with_or() -> None:
    assert _type_label(["string", "integer"]) == "string or integer"
