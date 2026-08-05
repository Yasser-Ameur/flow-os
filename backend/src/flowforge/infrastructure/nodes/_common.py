"""Shared helpers for the built-in core node plugins.

The executor delivers inputs to a node keyed by the *source node id* (for
example ``{"n1": {"amount": 42}}``). Most core nodes want a flat mapping keyed
by field name instead, so this module provides the flattening helper they share.
"""

from __future__ import annotations

from collections.abc import Mapping


def merge_inputs(
    inputs: Mapping[str, object], workflow_inputs: Mapping[str, object]
) -> dict[str, object]:
    """Flatten upstream outputs and the workflow payload into one mapping.

    * Upstream outputs that are mappings are merged by key.
    * Non-mapping upstream outputs are exposed under their source node id.
    * The workflow payload is merged last and wins on key conflicts.

    This lets ``core.template`` and ``core.condition`` reference data by field
    name (for example ``$amount`` or ``input.amount``) regardless of how many
    upstream nodes feed them.
    """
    merged: dict[str, object] = {}
    for source_id, value in inputs.items():
        if isinstance(value, Mapping):
            merged.update(value)
        else:
            merged[source_id] = value
    merged.update(workflow_inputs)
    return merged
