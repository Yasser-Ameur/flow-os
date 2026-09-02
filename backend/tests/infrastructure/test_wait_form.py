"""``core.wait``'s optional resume form config: identifiers, uniqueness, types."""

from __future__ import annotations

from uuid import uuid4

from flowforge.infrastructure.nodes.wait import WaitNode, validate_form
from flowforge_sdk import NodeContext


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="w",
        node_name="wait",
        attempt=1,
        **kwargs,
    )


async def test_run_suspends_with_no_form_configured() -> None:
    result = await WaitNode().run(_context(config={"reason": "approval needed"}))

    assert result.suspended
    assert result.reason == "approval needed"


async def test_run_suspends_with_a_well_formed_form() -> None:
    form = {
        "title": "Approve this run?",
        "fields": [
            {"key": "decision", "label": "Decision", "type": "select", "options": ["yes", "no"]},
        ],
    }

    result = await WaitNode().run(_context(config={"form": form}))

    assert result.suspended


async def test_run_fails_on_duplicate_field_keys() -> None:
    form = {
        "title": "Approve",
        "fields": [
            {"key": "decision", "label": "Decision", "type": "text"},
            {"key": "decision", "label": "Decision again", "type": "text"},
        ],
    }

    result = await WaitNode().run(_context(config={"form": form}))

    assert not result.suspended
    assert result.error is not None
    assert "not unique" in result.error


async def test_run_fails_on_non_identifier_key() -> None:
    form = {
        "title": "Approve",
        "fields": [{"key": "not an identifier", "label": "Decision", "type": "text"}],
    }

    result = await WaitNode().run(_context(config={"form": form}))

    assert not result.suspended
    assert result.error is not None
    assert "identifier" in result.error


async def test_run_fails_on_unknown_field_type() -> None:
    form = {
        "title": "Approve",
        "fields": [{"key": "decision", "label": "Decision", "type": "date"}],
    }

    result = await WaitNode().run(_context(config={"form": form}))

    assert not result.suspended
    assert result.error is not None


def test_validate_form_accepts_none() -> None:
    assert validate_form(None) is None


def test_validate_form_rejects_non_mapping() -> None:
    assert validate_form("nope") is not None


def test_validate_form_rejects_fields_that_are_not_an_array() -> None:
    assert validate_form({"title": "t", "fields": "nope"}) is not None
