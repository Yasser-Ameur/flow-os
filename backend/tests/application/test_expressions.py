"""Tests for the expression and template engine."""

from __future__ import annotations

import pytest

from flowforge.application.expressions import (
    ExpressionError,
    evaluate,
    interpolate,
    satisfies,
)


def _context(**values: object) -> dict[str, object]:
    return values


def test_literals() -> None:
    assert evaluate("42", {}) == 42
    assert evaluate("3.5", {}) == 3.5
    assert evaluate("'hi'", {}) == "hi"
    assert evaluate('"hi"', {}) == "hi"
    assert evaluate("true", {}) is True
    assert evaluate("false", {}) is False
    assert evaluate("null", {}) is None


def test_arithmetic_precedence() -> None:
    assert evaluate("1 + 2 * 3", {}) == 7
    assert evaluate("(1 + 2) * 3", {}) == 9
    assert evaluate("10 / 4", {}) == 2.5
    assert evaluate("10 % 3", {}) == 1
    assert evaluate("10 - 2 - 3", {}) == 5


def test_unary_minus() -> None:
    assert evaluate("-5", {}) == -5
    assert evaluate("--5", {}) == 5
    assert evaluate("-value", _context(value=3)) == -3


def test_string_concatenation() -> None:
    assert evaluate("'foo' + 'bar'", {}) == "foobar"


def test_string_concat_with_number_fails() -> None:
    with pytest.raises(ExpressionError, match="concatenate"):
        evaluate("'foo' + 1", {})


def test_division_by_zero() -> None:
    with pytest.raises(ExpressionError, match="division by zero"):
        evaluate("1 / 0", {})


def test_modulo_by_zero() -> None:
    with pytest.raises(ExpressionError, match="modulo by zero"):
        evaluate("1 % 0", {})


def test_arithmetic_on_non_number() -> None:
    with pytest.raises(ExpressionError, match="expected a number"):
        evaluate("'x' - 1", {})


def test_reference_resolution_nested() -> None:
    context = _context(user={"name": "Ada", "meta": {"age": 37}})
    assert evaluate("user.name", context) == "Ada"
    assert evaluate("user.meta.age", context) == 37


def test_reference_unknown_variable() -> None:
    with pytest.raises(ExpressionError, match="unknown variable"):
        evaluate("missing", {})


def test_reference_unknown_nested() -> None:
    with pytest.raises(ExpressionError, match="unknown variable"):
        evaluate("user.nope", _context(user={}))


def test_reference_through_non_mapping() -> None:
    with pytest.raises(ExpressionError, match="not a mapping"):
        evaluate("user.name", _context(user="Ada"))


def test_comparisons() -> None:
    context = _context(age=37, name="Ada")
    assert evaluate("age >= 18", context) is True
    assert evaluate("age < 18", context) is False
    assert evaluate("age == 37", context) is True
    assert evaluate("age != 37", context) is False
    assert evaluate("age <= 37", context) is True
    assert evaluate("name == 'Ada'", context) is True
    assert evaluate("'b' > 'a'", context) is True


def test_comparison_mixed_types_fails() -> None:
    with pytest.raises(ExpressionError, match="cannot compare"):
        evaluate("1 < 'a'", {})


def test_comparison_mixed_number_kinds_works() -> None:
    assert evaluate("1 < 1.5", {}) is True
    assert evaluate("2.0 >= 2", {}) is True


def test_comparison_null_values_fail() -> None:
    with pytest.raises(ExpressionError, match="cannot compare"):
        evaluate("null < null", {})


def test_equality_works_across_types() -> None:
    assert evaluate("1 == '1'", {}) is False
    assert evaluate("1 != '1'", {}) is True
    assert evaluate("null == null", {}) is True


def test_boolean_logic() -> None:
    context = _context(a=True, b=False, n=0)
    assert evaluate("a and b", context) is False
    assert evaluate("a or b", context) is True
    assert evaluate("not a", context) is False
    assert evaluate("not b", context) is True
    assert evaluate("a and (b or a)", context) is True


def test_boolean_precedence_and_over_or() -> None:
    assert evaluate("true or false and false", {}) is True
    assert evaluate("(true or false) and false", {}) is False


def test_and_short_circuits() -> None:
    assert evaluate("false and 1 / 0", {}) is False


def test_or_short_circuits() -> None:
    assert evaluate("true or 1 / 0", {}) is True


def test_not_binds_tightly() -> None:
    assert evaluate("not 1 == 2", {}) is False
    assert evaluate("not (1 == 2)", {}) is True
    assert evaluate("not a == b", _context(a=True, b=True)) is False


def test_tokenizer_rejects_stray_characters() -> None:
    with pytest.raises(ExpressionError, match="unexpected character"):
        evaluate("1 $ 2", {})


def test_unterminated_string() -> None:
    with pytest.raises(ExpressionError, match="unterminated string"):
        evaluate("'oops", {})


def test_escape_at_end_of_source() -> None:
    with pytest.raises(ExpressionError, match="unterminated string"):
        evaluate("'trailing\\", {})


def test_unknown_escape() -> None:
    with pytest.raises(ExpressionError, match="unknown escape"):
        evaluate(r"'a\qb'", {})


def test_string_escapes() -> None:
    assert evaluate(r"'a\nb'", {}) == "a\nb"
    assert evaluate(r"'a\'b'", {}) == "a'b"
    assert evaluate(r'"say \"hi\""', {}) == 'say "hi"'


def test_dangling_operator_fails() -> None:
    with pytest.raises(ExpressionError, match="unexpected token"):
        evaluate("1 +", {})


def test_unbalanced_parenthesis_fails() -> None:
    with pytest.raises(ExpressionError, match=r"expected '\)'"):
        evaluate("(1 + 2", {})


def test_stray_parenthesis_fails() -> None:
    with pytest.raises(ExpressionError, match="unexpected token"):
        evaluate("1)", {})


def test_dangling_dot_fails() -> None:
    with pytest.raises(ExpressionError, match="identifier after"):
        evaluate("user.", {})


def test_satisfies() -> None:
    assert satisfies(None, {}) is True
    assert satisfies("", {}) is True
    assert satisfies("   ", {}) is True
    assert satisfies("true", {}) is True
    assert satisfies("1 > 2", {}) is False
    assert satisfies("age >= 18", _context(age=21)) is True


def test_satisfies_invalid_expression() -> None:
    with pytest.raises(ExpressionError):
        satisfies("1 +", {})


def test_interpolate_plain_string_unchanged() -> None:
    assert interpolate("hello", {}) == "hello"
    assert interpolate(42, {}) == 42
    assert interpolate(None, {}) is None


def test_interpolate_whole_string_returns_typed_value() -> None:
    assert interpolate("{{ 1 + 1 }}", {}) == 2
    assert interpolate("{{ name }}", _context(name="Ada")) == "Ada"


def test_interpolate_embedded_placeholders() -> None:
    assert (
        interpolate("Hello {{ name }}, you are {{ age }}.", _context(name="Ada", age=37))
        == "Hello Ada, you are 37."
    )


def test_interpolate_null_renders_empty() -> None:
    assert interpolate("value: {{ missing }}", _context(missing=None)) == "value: "


def test_interpolate_multiple_inline() -> None:
    assert interpolate("{{ a }}{{ b }}", _context(a=1, b=2)) == "12"


def test_interpolate_unclosed_delimiter() -> None:
    with pytest.raises(ExpressionError, match="unclosed"):
        interpolate("hello {{ name", {})
    with pytest.raises(ExpressionError, match="unclosed"):
        interpolate("{{ a }} then {{ b", _context(a=1))


def test_interpolate_newlines_inside_expression() -> None:
    assert interpolate("{{ 1 +\n 2 }}", {}) == 3
