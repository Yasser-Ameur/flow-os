"""Plugin discovery adapters.

Plugins declare a ``flowforge.capabilities`` entry point whose value is a
:class:`~flowforge_contracts.capability.CapabilityManifest` instance, a JSON-like
mapping, or a zero-arg callable returning either. :class:`EntryPointPluginDiscovery`
finds the distributions installed under the requested directories and returns
their manifests, so the application layer can register them without knowing how
they were packaged.

``flowforge.capabilities`` is an entry-point *group name*, not a Python package
or module: no ``flowforge.capabilities`` package exists and nothing should import
it. Plugins register the group via packaging metadata, never by importing it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path
from typing import TYPE_CHECKING

from flowforge_contracts.capability import CapabilityManifest

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

#: Entry point group plugins register under.
CAPABILITY_GROUP = "flowforge.capabilities"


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

    async def discover(self, directories: Sequence[str]) -> Sequence[CapabilityManifest]:
        """Return the manifest of every plugin installed under *directories*."""
        scan = _resolve_directories(directories)
        manifests: list[CapabilityManifest] = []
        for entry_point in entry_points().select(group=self._group):
            if not self._installed_under(entry_point, scan):
                continue
            manifest = self._resolve(entry_point)
            if manifest is not None:
                manifests.append(manifest)
        return manifests

    def _installed_under(self, entry_point: EntryPoint, scan: Sequence[Path]) -> bool:
        dist = entry_point.dist
        if dist is None:
            return False
        for package_path in dist.files or ():
            located = Path(str(dist.locate_file(package_path))).resolve()
            if any(located.is_relative_to(directory) for directory in scan):
                return True
        return False

    def _resolve(self, entry_point: EntryPoint) -> CapabilityManifest | None:
        try:
            value = entry_point.load()
        except Exception as exc:
            logger.warning("failed to load plugin %r: %s", entry_point.name, exc)
            return None
        return self._coerce(value, entry_point.name)

    def _coerce(self, value: object, name: str) -> CapabilityManifest | None:
        if isinstance(value, CapabilityManifest):
            return value
        if isinstance(value, Mapping):
            try:
                return CapabilityManifest.from_mapping(value)
            except ValueError as exc:
                logger.warning("plugin %r published an invalid manifest: %s", name, exc)
                return None
        if callable(value):
            try:
                return self._coerce(value(), name)
            except Exception as exc:
                logger.warning("plugin %r manifest factory failed: %s", name, exc)
                return None
        to_mapping = getattr(value, "to_mapping", None)
        if callable(to_mapping):
            try:
                return self._coerce(to_mapping(), name)
            except Exception as exc:
                logger.warning("plugin %r manifest serialization failed: %s", name, exc)
                return None
        logger.warning("plugin %r did not resolve to a capability manifest", name)
        return None
