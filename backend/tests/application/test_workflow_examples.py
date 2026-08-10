"""Every workflow shipped under ``examples/workflows`` stays loadable.

The JSON files are parsed exactly as the API would parse a create request
(through ``WorkflowCreate`` and the same node/edge conversion helpers), then
validated and compiled. Any drift between an example and the current workflow
rules breaks this suite.
"""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.domain.ids import WorkflowId
from flowforge.domain.workflow import Workflow
from flowforge.presentation.api.schemas import WorkflowCreate
from flowforge.presentation.api.workflows import _to_edge, _to_node

EXAMPLES = Path(__file__).resolve().parents[3] / "examples" / "workflows"

WORKFLOW_FILES = sorted(EXAMPLES.glob("*.json"))


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=lambda path: path.stem)
def test_example_workflow_compiles(path: Path) -> None:
    body = WorkflowCreate.model_validate(json.loads(path.read_text(encoding="utf-8")))
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name=body.name,
        description=body.description,
        nodes=[_to_node(node) for node in body.nodes],
        edges=[_to_edge(edge) for edge in body.edges],
    )
    assert workflow.validate() == ()
    compile_workflow(workflow)
