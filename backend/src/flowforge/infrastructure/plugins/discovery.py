"""Plugin discovery adapters.

Plugins declare a ``flowforge.capabilities`` entry point whose value is a
:class:`~flowforge_contracts.capability.CapabilityManifest` instance, a JSON-like
mapping, or a zero-arg callable returning either. :class:`EntryPointPluginDiscovery`
finds the installed distributions that publish one and returns each as a
:class:`~flowforge.application.ports.PluginPackage`, so the application layer can
register them without knowing how they were packaged — and so a host can later
launch exactly that distribution.

``flowforge.capabilities`` is an entry-point *group name*, not a Python package
or module: no ``flowforge.capabilities`` package exists and nothing should import
it. Plugins register the group via packaging metadata, never by importing it.

Directory scoping
-----------------

``directories`` restricts discovery to distributions installed *under* those
paths — the model for a deployment that keeps third-party plugins in a
dedicated, separately managed tree. An empty sequence means "no directory
restriction": every installed distribution that publishes a capability is
discovered, which is what an operator expects after installing a plugin into
the service environment. The installed environment is the trust boundary in
that mode; see ``docs/plugins.md`` for the security expectations.
"""

from __future__ import annotations

import logging
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path
from typing import TYPE_CHECKING

from flowforge.application.ports import PluginPackage
from flowforge.infrastructure.plugins.isolation import (
    CAPABILITY_GROUP,
    PluginIsolationError,
    coerce_manifest,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

__all__ = ["CAPABILITY_GROUP", "EntryPointPluginDiscovery"]


def _resolve_directories(directories: Sequence[str]) -> tuple[Path, ...]:
    return tuple(Path(directory).resolve() for directory in directories)


class EntryPointPluginDiscovery:
    """Scans installed distributions for plugin capability manifests.

    Args:
        group: Entry point group used for plugin discovery. Overridable so a
            deployment can use a custom plugin set.
    """

    def __init__(self, *, group: str = CAPABILITY_GROUP) -> None:
        self._group = group

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        """Return every plugin package discoverable under *directories*.

        An empty *directories* means no directory restriction; see the module
        docstring. A distribution whose entry point cannot be loaded or does
        not resolve to a manifest is skipped and logged, so one broken plugin
        never hides the healthy ones.
        """
        scan = _resolve_directories(directories)
        packages: list[PluginPackage] = []
        for entry_point in entry_points().select(group=self._group):
            distribution = self._distribution_name(entry_point)
            if distribution is None:
                logger.warning(
                    "skipping plugin entry point %r: no owning distribution", entry_point.name
                )
                continue
            if scan and not self._installed_under(entry_point, scan):
                continue
            package = self._resolve(entry_point, distribution)
            if package is not None:
                packages.append(package)
        return packages

    @staticmethod
    def _distribution_name(entry_point: EntryPoint) -> str | None:
        dist = entry_point.dist
        if dist is None or not dist.name:
            return None
        return dist.name

    def _installed_under(self, entry_point: EntryPoint, scan: Sequence[Path]) -> bool:
        dist = entry_point.dist
        if dist is None:
            return False
        for package_path in dist.files or ():
            located = Path(str(dist.locate_file(package_path))).resolve()
            if any(located.is_relative_to(directory) for directory in scan):
                return True
        return False

    def _resolve(self, entry_point: EntryPoint, distribution: str) -> PluginPackage | None:
        source = f"plugin {distribution!r} entry point {entry_point.name!r}"
        try:
            value = entry_point.load()
        except Exception as exc:
            logger.warning("failed to load plugin %r: %s", entry_point.name, exc)
            return None
        try:
            manifest = coerce_manifest(value, source=source)
        except PluginIsolationError as exc:
            logger.warning("%s", exc)
            return None
        return PluginPackage(distribution=distribution, manifest=manifest)
