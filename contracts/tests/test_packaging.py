"""Packaging regression tests.

The contracts package defines its wire shapes as dataclasses only; there is
no ``flowforge_contracts.schemas`` module. These tests guard against stale
references creeping back into the package.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path


def test_schemas_module_does_not_exist() -> None:
    assert importlib.util.find_spec("flowforge_contracts.schemas") is None


def test_no_stale_schemas_references_in_package() -> None:
    src = Path(__file__).resolve().parents[1] / "src"
    pattern = re.compile(r"flowforge_contracts\.schemas\b")
    offenders = []
    for path in sorted((src / "flowforge_contracts").glob("*.py")):
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if pattern.search(line):
                offenders.append(f"{path}:{lineno}")
    assert offenders == []
