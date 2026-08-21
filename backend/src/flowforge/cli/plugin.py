"""``flowforge plugin`` — author, validate, and inspect FlowOS plugins.

A plugin author should be able to go from nothing to a working, installable
package without reading FlowOS internals. Three commands cover the loop:

* ``init`` scaffolds a package that already does everything right — capability
  manifest derived from the nodes, both entry-point groups registered, node
  effects declared, a test that checks packaging.
* ``validate`` answers "will the host accept this?" *before* a deployment
  does, running the same checks the runtime runs at registration.
* ``inspect`` shows what an operator will see: nodes, effects, credentials,
  permissions, runtime.

Nothing here reaches into the runtime's private surface — the commands call
the same discovery, isolation, and validation code the host uses, so a green
``validate`` means the host will genuinely accept the package.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from flowforge.application.contracts import validate_manifest
from flowforge.infrastructure.plugins.isolation import (
    PluginIsolationError,
    load_capability_runtime,
    load_manifests,
)
from flowforge_contracts.capability import CapabilityManifest

if TYPE_CHECKING:
    from collections.abc import Sequence

_TEMPLATE_NODES = '''"""Nodes provided by {dist}."""

from __future__ import annotations

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class GreetNode(BaseNode):
    """Builds a greeting from the run payload."""

    manifest = NodeManifest(
        node_type="{namespace}.greet",
        display_name="Greet",
        description="Builds a greeting from the run payload.",
        category="{namespace}",
        version="1.0.0",
        output_keys=("greeting",),
        config_schema={{
            "name_key": {{
                "type": "string",
                "description": "Payload key holding the name to greet.",
            }}
        }},
        # Declare what this node does to the outside world. FlowOS uses it to
        # decide whether a *lost* outcome may be retried. UNSAFE is the
        # default; say PURE/READ_ONLY/IDEMPOTENT only when it is true.
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        key = context.config.get("name_key", "name")
        if not isinstance(key, str) or not key.strip():
            return NodeResult.failure("config key 'name_key' must be a non-empty string")
        name = context.workflow_inputs.get(key)
        if not isinstance(name, str) or not name.strip():
            return NodeResult.failure(f"payload key {{key!r}} must be a non-empty string")
        return NodeResult.success({{"greeting": f"Hello, {{name}}!"}})
'''

_TEMPLATE_INIT = '''"""{dist} — a FlowOS plugin.

Install this package into the FlowOS environment and restart the API; the
nodes appear under ``GET /nodes``. See ``docs/plugins.md`` in FlowOS for the
full authoring guide.
"""

from __future__ import annotations

from flowforge_sdk import RUNTIME_IN_PROCESS, capability_manifest

from {module}.nodes import GreetNode

#: What this plugin is and which node types it owns.
#:
#: Built from the node manifests themselves, so the declaration cannot drift
#: from the code. Switch ``supported_runtime`` to ``RUNTIME_PROCESS`` to have
#: the host run this package in its own operating-system process.
CAPABILITY = capability_manifest(
    capability_id="{namespace}",
    display_name="{display}",
    version="0.1.0",
    description="A FlowOS plugin.",
    supported_runtime=RUNTIME_IN_PROCESS,
    # Declare what the plugin needs to reach, for operator review. Add
    # PluginPermission.CREDENTIALS if any node declares required_credentials.
    permissions=(),
    nodes=[GreetNode.manifest],
)

__all__ = ["CAPABILITY", "GreetNode"]
'''

_TEMPLATE_PYPROJECT = """[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "{dist}"
version = "0.1.0"
description = "A FlowOS plugin."
requires-python = ">=3.13"
dependencies = ["flowforge-sdk"]

# The capability manifest the host discovers, validates, and isolates.
[project.entry-points."flowforge.capabilities"]
"{namespace}" = "{module}:CAPABILITY"

# The node implementations the capability's node types resolve to.
[project.entry-points."flowforge.nodes"]
"{namespace}.greet" = "{module}.nodes:GreetNode"

[dependency-groups]
dev = ["pytest>=8.3,<9", "pytest-asyncio>=0.25,<1"]

[tool.hatch.build.targets.wheel]
packages = ["src/{module}"]

[tool.pytest.ini_options]
# Node tests are async; without this every one of them is skipped with
# "async def functions are not natively supported".
asyncio_mode = "auto"
testpaths = ["tests"]
# Run the node tests before installing the package, so the authoring loop is
# edit -> pytest rather than edit -> reinstall -> pytest.
pythonpath = ["src"]
"""

_TEMPLATE_TEST = '''"""Tests for {dist}."""

from __future__ import annotations

from uuid import uuid4

from flowforge_sdk import NodeContext

from {module} import CAPABILITY, GreetNode


def _context(config: dict[str, object], payload: dict[str, object]) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
        workflow_inputs=payload,
    )


async def test_greet_builds_a_greeting() -> None:
    result = await GreetNode().run(_context({{"name_key": "name"}}, {{"name": "Ada"}}))

    assert result.succeeded
    assert result.outputs == {{"greeting": "Hello, Ada!"}}


async def test_greet_rejects_a_missing_name() -> None:
    result = await GreetNode().run(_context({{"name_key": "name"}}, {{}}))

    assert not result.succeeded


def test_capability_declares_exactly_the_implemented_nodes() -> None:
    """Guards the mistake a packaging error would otherwise hide."""
    declared = {{node["node_type"] for node in CAPABILITY["nodes"]}}

    assert declared == {{GreetNode.manifest.node_type}}
'''


def _scaffold(directory: Path, *, namespace: str) -> list[Path]:
    """Write the plugin template into *directory*, returning created files."""
    module = f"flowos_{namespace.replace('.', '_').replace('-', '_')}_nodes"
    dist = f"flowos-{namespace.replace('.', '-').replace('_', '-')}-nodes"
    display = namespace.replace(".", " ").replace("_", " ").title()

    package = directory / "src" / module
    package.mkdir(parents=True, exist_ok=True)
    (directory / "tests").mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    for path, content in (
        (package / "nodes.py", _TEMPLATE_NODES.format(dist=dist, namespace=namespace)),
        (
            package / "__init__.py",
            _TEMPLATE_INIT.format(dist=dist, module=module, namespace=namespace, display=display),
        ),
        (
            directory / "pyproject.toml",
            _TEMPLATE_PYPROJECT.format(dist=dist, module=module, namespace=namespace),
        ),
        (
            directory / "tests" / f"test_{module}.py",
            _TEMPLATE_TEST.format(dist=dist, module=module),
        ),
    ):
        path.write_text(content, encoding="utf-8")
        written.append(path)
    return written


def _cmd_init(args: argparse.Namespace) -> int:
    directory = Path(args.directory).resolve()
    if directory.exists() and any(directory.iterdir()) and not args.force:
        print(f"error: {directory} is not empty (use --force to overwrite)", file=sys.stderr)
        return 2
    directory.mkdir(parents=True, exist_ok=True)
    written = _scaffold(directory, namespace=args.namespace)
    print(f"Created a FlowOS plugin in {directory}")
    for path in written:
        print(f"  {path.relative_to(directory)}")
    print()
    print("Next:")
    print(f"  cd {directory} && pytest          # node tests, no install needed")
    print(f"  pip install -e {directory}        # register the entry points")
    print(f"  flowforge plugin validate {args.namespace}   # what the host will check")
    return 0


def _resolve_manifest(target: str) -> tuple[CapabilityManifest, str | None]:
    """Return the manifest named by *target*, and its distribution if known.

    *target* is either a path to a JSON manifest or the id of an installed
    capability. Accepting both means an author can validate before installing
    and an operator can inspect after.
    """
    path = Path(target)
    if path.is_file():
        return CapabilityManifest.from_mapping(json.loads(path.read_text(encoding="utf-8"))), None

    from flowforge.infrastructure.plugins.isolation import capability_distributions

    for distribution in sorted(capability_distributions()):
        for manifest in load_manifests(distribution):
            if manifest.id == target:
                return manifest, distribution
    raise LookupError(f"no installed capability {target!r} and no manifest file at that path")


def _cmd_validate(args: argparse.Namespace) -> int:
    try:
        manifest, distribution = _resolve_manifest(args.target)
    except (LookupError, PluginIsolationError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    problems: list[str] = [
        f"{violation.field}: {violation.message}" for violation in validate_manifest(manifest)
    ]

    # The check a manifest alone cannot make: does the package actually
    # implement every node type it promises? This is the failure that would
    # otherwise surface as a plugin refusing to start in production.
    if distribution is not None:
        try:
            load_capability_runtime(distribution, manifest.id)
        except PluginIsolationError as exc:
            problems.append(str(exc))
    else:
        print("note: manifest file only; install the package to check its node runners")

    if problems:
        print(f"{manifest.id}: INVALID", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print(f"{manifest.id}: valid ({len(manifest.nodes)} node type(s))")
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    try:
        manifest, distribution = _resolve_manifest(args.target)
    except (LookupError, PluginIsolationError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(manifest.to_mapping(), indent=2, sort_keys=True))
        return 0

    print(f"{manifest.display_name} ({manifest.id}) {manifest.version}")
    if distribution:
        print(f"  distribution   {distribution}")
    print(f"  runtime        {manifest.supported_runtime.value}")
    print(f"  protocol       >= {manifest.min_protocol_version}")
    permissions = ", ".join(item.value for item in manifest.permissions) or "none declared"
    print(f"  permissions    {permissions}")
    if manifest.description:
        print(f"  description    {manifest.description}")
    print("  nodes:")
    for node in manifest.nodes:
        print(f"    {node.node_type}  [{node.effect.value}]  {node.display_name}")
        for credential in node.required_credentials:
            scopes = ", ".join(credential.scopes) or "full payload"
            optional = " (optional)" if credential.optional else ""
            print(
                f"      credential {credential.name} "
                f"type={credential.credential_type} scopes={scopes}{optional}"
            )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build the ``flowforge plugin`` argument parser."""
    parser = argparse.ArgumentParser(
        prog="flowforge plugin",
        description="Author, validate, and inspect FlowOS plugins.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", help="scaffold a new plugin package")
    init.add_argument("directory", help="directory to create the plugin in")
    init.add_argument(
        "--namespace",
        required=True,
        help="capability id and node-type namespace, e.g. 'acme' or 'acme.crm'",
    )
    init.add_argument("--force", action="store_true", help="write into a non-empty directory")
    init.set_defaults(func=_cmd_init)

    validate = sub.add_parser(
        "validate", help="check a manifest the way the host checks it at registration"
    )
    validate.add_argument("target", help="installed capability id, or a path to a manifest JSON")
    validate.set_defaults(func=_cmd_validate)

    inspect = sub.add_parser("inspect", help="show what an operator will see")
    inspect.add_argument("target", help="installed capability id, or a path to a manifest JSON")
    inspect.add_argument("--json", action="store_true", help="print the raw manifest")
    inspect.set_defaults(func=_cmd_inspect)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``flowforge plugin``."""
    args = build_parser().parse_args(argv)
    exit_code: int = args.func(args)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
