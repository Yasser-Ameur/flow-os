"""The ``flowforge`` command line.

Two subcommand groups: ``plugin``, covering the authoring loop (scaffold a
package, check it the way the host will, inspect what an operator sees), and
``worker``, which runs the job worker as its own process. Adding a group
means adding a module here and a line in :func:`main`; the CLI deliberately
has no framework.
"""

from __future__ import annotations

import argparse
import sys
from typing import TYPE_CHECKING

from flowforge import __version__
from flowforge.cli import plugin, worker

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ["main"]


def main(argv: Sequence[str] | None = None) -> int:
    """Dispatch a ``flowforge`` command and return its exit code."""
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(prog="flowforge", description="FlowOS command line utilities.")
    parser.add_argument("--version", action="version", version=f"flowos {__version__}")
    parser.add_argument(
        "group",
        choices=["plugin", "worker"],
        help="command group",
    )
    # Only the group is parsed here; everything after it belongs to the
    # subcommand, which owns its own parser and its own --help.
    known, _ = parser.parse_known_args(argv[:1])
    if known.group == "plugin":
        return plugin.main(argv[1:])
    if known.group == "worker":
        return worker.main(argv[1:])
    parser.error(f"unknown command group {known.group!r}")  # pragma: no cover
    return 2  # pragma: no cover - parser.error exits


if __name__ == "__main__":
    sys.exit(main())
