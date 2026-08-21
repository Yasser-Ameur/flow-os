"""A small expression and template engine for workflow configuration.

Expressions let workflows reference execution data (previous node outputs,
workflow inputs, node configuration) and encode conditional branches. The
language is intentionally small: literals, dotted references, arithmetic,
comparisons, and boolean logic.

Grammar (loosest to tightest binding)::

    or          := and ("or" and)*
    and         := comparison ("and" comparison)*
    comparison  := additive (("==" | "!=" | "<" | "<=" | ">" | ">=") additive)*
    additive    := multiplicative (("+" | "-") multiplicative)*
    multiplicative := unary (("*" | "/" | "%") unary)*
    unary       := ("-" | "not") unary | primary
    primary     := NUMBER | STRING | "true" | "false" | "null"
                 | reference | "(" or ")"

References are dotted paths resolved against a :class:`Mapping` context, e.g.
``trigger.payload.amount``. A missing or un-mappable path raises
:class:`ExpressionError`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Sequence


class ExpressionError(ValueError):
    """Raised when an expression cannot be tokenized, parsed, or evaluated."""


@dataclass(frozen=True)
class LiteralNode:
    """A literal value baked into the expression."""

    value: object


@dataclass(frozen=True)
class ReferenceNode:
    """A dotted path into the evaluation context."""

    parts: tuple[str, ...]


@dataclass(frozen=True)
class UnaryNode:
    """A unary ``-`` or ``not`` application."""

    op: str
    operand: AST


@dataclass(frozen=True)
class BinaryNode:
    """A binary operator application."""

    op: str
    left: AST
    right: AST


type AST = LiteralNode | ReferenceNode | UnaryNode | BinaryNode

_LEFT_PAREN = "("
_COMPARISON_OPS = ("==", "!=", "<", "<=", ">", ">=")
_ADDITIVE_OPS = ("+", "-")
_MULTIPLICATIVE_OPS = ("*", "/", "%")
_KEYWORDS = frozenset({"and", "or", "not", "true", "false", "null"})
_TEMPLATE_PATTERN = re.compile(r"\{\{(.*?)\}\}", re.DOTALL)


class _Token(NamedTuple):
    kind: str
    value: object
    position: int


def evaluate(expression: str, context: Mapping[str, object]) -> object:
    """Parse and evaluate ``expression`` against ``context``.

    Args:
        expression: Source text of the expression.
        context: Read-only variable namespace for dotted references.

    Returns:
        The value produced by evaluating the expression.

    Raises:
        ExpressionError: If the expression is malformed or references unknown
            data, or when an operation is applied to incompatible types.
    """
    return _eval_node(_parse(expression), context)


def validate_expression(expression: str) -> None:
    """Parse ``expression`` without resolving its run-time references."""
    _parse(expression)


def satisfies(condition: str | None, context: Mapping[str, object]) -> bool:
    """Return whether ``condition`` is truthy when evaluated.

    ``None`` or blank conditions are always satisfied.

    Raises:
        ExpressionError: If the condition is malformed or cannot be evaluated.
    """
    if condition is None or condition.strip() == "":
        return True
    return bool(evaluate(condition, context))


def interpolate(value: object, context: Mapping[str, object]) -> object:
    """Render ``{{ expression }}`` placeholders inside a string value.

    * Non-string values are returned unchanged.
    * A string that is exactly one placeholder returns the evaluated value with
      its original type.
    * Otherwise each placeholder is replaced with the string form of its value;
      ``null`` renders as an empty string.
    * A stray ``{{`` without a closing ``}}`` is an error.

    Raises:
        ExpressionError: If a placeholder cannot be evaluated.
    """
    if not isinstance(value, str):
        return value
    matches = list(_TEMPLATE_PATTERN.finditer(value))
    if not matches:
        _reject_unclosed(value)
        return value
    if len(matches) == 1 and matches[0].span() == (0, len(value)):
        return evaluate(matches[0].group(1), context)
    pieces: list[str] = []
    cursor = 0
    for match in matches:
        literal = value[cursor : match.start()]
        _reject_unclosed(literal)
        pieces.append(literal)
        pieces.append(_render(evaluate(match.group(1), context)))
        cursor = match.end()
    tail = value[cursor:]
    _reject_unclosed(tail)
    pieces.append(tail)
    return "".join(pieces)


def _render(value: object) -> str:
    if value is None:
        return ""
    return str(value)


def _reject_unclosed(piece: str) -> None:
    if "{{" in piece:
        raise ExpressionError("unclosed expression delimiter")


def _parse(expression: str) -> AST:
    return _Parser(_tokenize(expression)).parse()


def _tokenize(source: str) -> list[_Token]:
    tokens: list[_Token] = []
    position = 0
    length = len(source)
    while position < length:
        char = source[position]
        if char.isspace():
            position += 1
            continue
        if char.isdigit():
            start = position
            while position < length and source[position].isdigit():
                position += 1
            if position < length and source[position] == ".":
                position += 1
                while position < length and source[position].isdigit():
                    position += 1
            text = source[start:position]
            tokens.append(_Token("number", float(text) if "." in text else int(text), start))
            continue
        if char in ("'", '"'):
            value, next_position = _scan_string(source, position)
            tokens.append(_Token("string", value, position))
            position = next_position
            continue
        if char.isalpha() or char == "_":
            start = position
            while position < length and (source[position].isalnum() or source[position] == "_"):
                position += 1
            word = source[start:position]
            tokens.append(_Token("kw" if word in _KEYWORDS else "ident", word, start))
            continue
        pair = source[position : position + 2]
        if pair in _COMPARISON_OPS:
            tokens.append(_Token("op", pair, position))
            position += 2
            continue
        if char in "<>+-*/%().":
            tokens.append(_Token("op", char, position))
            position += 1
            continue
        raise ExpressionError(f"unexpected character {char!r} at {position}")
    tokens.append(_Token("eof", "", length))
    return tokens


def _scan_string(source: str, position: int) -> tuple[str, int]:
    """Extract the string literal starting at ``position``.

    Returns the decoded value and the index just past the closing quote.
    """
    quote = source[position]
    position += 1
    length = len(source)
    chars: list[str] = []
    while position < length:
        char = source[position]
        if char == "\\":
            position += 1
            if position >= length:
                raise ExpressionError(f"unterminated string literal at {position - 1}")
            escape = source[position]
            mapped = {"n": "\n", "t": "\t", "r": "\r", "'": "'", '"': '"', "\\": "\\"}
            if escape not in mapped:
                raise ExpressionError(f"unknown escape '\\{escape}' at {position}")
            chars.append(mapped[escape])
            position += 1
            continue
        if char == quote:
            return "".join(chars), position + 1
        chars.append(char)
        position += 1
    raise ExpressionError(f"unterminated string literal at {position - 1}")


class _Parser:
    """Recursive-descent parser producing an :data:`AST`."""

    def __init__(self, tokens: Sequence[_Token]) -> None:
        self._tokens = tokens
        self._index = 0

    def parse(self) -> AST:
        node = self._parse_or()
        self._expect_eof()
        return node

    def _peek(self) -> _Token:
        return self._tokens[self._index]

    def _advance(self) -> _Token:
        token = self._tokens[self._index]
        self._index += 1
        return token

    def _match_op(self, symbols: Sequence[str]) -> bool:
        token = self._peek()
        if token.kind == "op" and str(token.value) in symbols:
            self._index += 1
            return True
        return False

    def _parse_or(self) -> AST:
        node = self._parse_and()
        while self._peek().kind == "kw" and self._peek().value == "or":
            self._index += 1
            node = BinaryNode("or", node, self._parse_and())
        return node

    def _parse_and(self) -> AST:
        node = self._parse_comparison()
        while self._peek().kind == "kw" and self._peek().value == "and":
            self._index += 1
            node = BinaryNode("and", node, self._parse_comparison())
        return node

    def _parse_comparison(self) -> AST:
        node = self._parse_additive()
        while self._match_op(_COMPARISON_OPS):
            symbol = str(self._tokens[self._index - 1].value)
            node = BinaryNode(symbol, node, self._parse_additive())
        return node

    def _parse_additive(self) -> AST:
        node = self._parse_multiplicative()
        while self._match_op(_ADDITIVE_OPS):
            symbol = str(self._tokens[self._index - 1].value)
            node = BinaryNode(symbol, node, self._parse_multiplicative())
        return node

    def _parse_multiplicative(self) -> AST:
        node = self._parse_unary()
        while self._match_op(_MULTIPLICATIVE_OPS):
            symbol = str(self._tokens[self._index - 1].value)
            node = BinaryNode(symbol, node, self._parse_unary())
        return node

    def _parse_unary(self) -> AST:
        token = self._peek()
        if token.kind == "op" and token.value == "-":
            self._index += 1
            return UnaryNode("-", self._parse_unary())
        if token.kind == "kw" and token.value == "not":
            self._index += 1
            return UnaryNode("not", self._parse_unary())
        return self._parse_primary()

    def _parse_primary(self) -> AST:
        token = self._advance()
        if token.kind in ("number", "string"):
            return LiteralNode(token.value)
        if token.kind == "kw":
            if token.value == "true":
                return LiteralNode(True)
            if token.value == "false":
                return LiteralNode(False)
            if token.value == "null":
                return LiteralNode(None)
        if token.kind == "ident":
            parts = [str(token.value)]
            while self._peek().kind == "op" and self._peek().value == ".":
                self._index += 1
                part = self._advance()
                if part.kind != "ident":
                    raise ExpressionError(f"expected an identifier after '.' at {part.position}")
                parts.append(str(part.value))
            return ReferenceNode(tuple(parts))
        if token.kind == "op" and token.value == _LEFT_PAREN:
            node = self._parse_or()
            if not self._match_op((")",)):
                token = self._peek()
                raise ExpressionError(f"expected ')' at {token.position}")
            return node
        raise ExpressionError(f"unexpected token {token.value!r} at {token.position}")

    def _expect_eof(self) -> None:
        token = self._peek()
        if token.kind != "eof":
            raise ExpressionError(f"unexpected token {token.value!r} at {token.position}")


def _eval_node(node: AST, context: Mapping[str, object]) -> object:
    if isinstance(node, LiteralNode):
        return node.value
    if isinstance(node, ReferenceNode):
        return _resolve(context, node.parts)
    if isinstance(node, UnaryNode):
        value = _eval_node(node.operand, context)
        if node.op == "-":
            return -_to_number(value)
        return not bool(value)
    if isinstance(node, BinaryNode):
        if node.op == "and":
            left = _eval_node(node.left, context)
            return left if not bool(left) else _eval_node(node.right, context)
        if node.op == "or":
            left = _eval_node(node.left, context)
            return left if bool(left) else _eval_node(node.right, context)
        left = _eval_node(node.left, context)
        right = _eval_node(node.right, context)
        return _apply_operator(node.op, left, right)
    raise AssertionError("unreachable")  # pragma: no cover


def _apply_operator(op: str, left: object, right: object) -> object:
    if op == "+":
        if isinstance(left, str) or isinstance(right, str):
            if not isinstance(left, str) or not isinstance(right, str):
                raise ExpressionError("cannot concatenate a string with a non-string value")
            return left + right
        return _to_number(left) + _to_number(right)
    if op == "-":
        return _to_number(left) - _to_number(right)
    if op == "*":
        return _to_number(left) * _to_number(right)
    if op == "/":
        divisor = _to_number(right)
        if divisor == 0:
            raise ExpressionError("division by zero")
        return _to_number(left) / divisor
    if op == "%":
        divisor = _to_number(right)
        if divisor == 0:
            raise ExpressionError("modulo by zero")
        return _to_number(left) % divisor
    if op in ("==", "!="):
        equal = left == right
        return equal if op == "==" else not equal
    return _compare(op, left, right)


def _compare(op: str, left: object, right: object) -> bool:
    if (not _is_number(left) or not _is_number(right)) and (
        not isinstance(left, str) or not isinstance(right, str)
    ):
        raise ExpressionError(f"cannot compare {type(left).__name__} with {type(right).__name__}")
    left_any: Any = left
    right_any: Any = right
    if op == "<":
        return bool(left_any < right_any)
    if op == "<=":
        return bool(left_any <= right_any)
    if op == ">":
        return bool(left_any > right_any)
    return bool(left_any >= right_any)


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _to_number(value: object) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ExpressionError(f"expected a number, got {type(value).__name__}")
    return value


def _resolve(context: Mapping[str, object], parts: Sequence[str]) -> object:
    current: object = context
    for part in parts:
        if not isinstance(current, Mapping):
            raise ExpressionError(f"cannot resolve {'.'.join(parts)}: {part!r} is not a mapping")
        if part not in current:
            raise ExpressionError(f"unknown variable {'.'.join(parts)}")
        current = current[part]
    return current
