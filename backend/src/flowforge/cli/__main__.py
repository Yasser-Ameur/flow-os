"""Allow ``python -m flowforge.cli`` alongside the ``flowforge`` script."""

from __future__ import annotations

import sys

from flowforge.cli import main

if __name__ == "__main__":
    sys.exit(main())
