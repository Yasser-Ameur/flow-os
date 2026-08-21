"""Tests for entry-point plugin discovery."""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from typing import TYPE_CHECKING

import flowforge.infrastructure.plugins.discovery as discovery_module
from flowforge.infrastructure.plugins.discovery import CAPABILITY_GROUP, EntryPointPluginDiscovery
from flowforge_contracts.capability import CapabilityManifest, NodeContract

if TYPE_CHECKING:
    import pytest


class _FakeDistribution:
    def __init__(self, base: Path, names: list[str], name: str = "fake-dist") -> None:
        self._base = base
        self._names = names
        self.name = name

    @property
    def files(self) -> list[Path]:
        return [self._base / name for name in self._names]

    def locate_file(self, package_path: Path) -> Path:
        return self._base / package_path.name


class _FakeEntryPoint:
    def __init__(
        self,
        name: str,
        group: str,
        value: object,
        dist: _FakeDistribution | None,
    ) -> None:
        self.name = name
        self.group = group
        self.dist = dist
        self._value = value

    def load(self) -> object:
        return self._value


def _patch_entry_points(monkeypatch: pytest.MonkeyPatch, entries: list[_FakeEntryPoint]) -> None:
    class _Selectable:
        def select(self, *, group: str) -> list[_FakeEntryPoint]:
            return [entry for entry in entries if entry.group == group]

    monkeypatch.setattr(discovery_module, "entry_points", lambda: _Selectable())


def _manifest(capability_id: str, *, node_type: str | None = None) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name=capability_id,
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type or f"{capability_id}.x", display_name="X"),),
    )


async def test_discover_returns_manifests_under_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "p1",
                "flowforge.capabilities",
                _manifest("acme.one"),
                _FakeDistribution(tmp_path, ["p1/__init__.py"]),
            )
        ],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert [package.manifest.id for package in packages] == ["acme.one"]


async def test_discover_skips_distributions_outside_directories(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    elsewhere = tmp_path.parent / "elsewhere"
    elsewhere.mkdir()
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "p1",
                "flowforge.capabilities",
                _manifest("acme.one"),
                _FakeDistribution(elsewhere, ["p1/__init__.py"]),
            )
        ],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert packages == []


async def test_discover_accepts_mapping_and_callable_forms(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "mapping",
                "flowforge.capabilities",
                _manifest("acme.map").to_mapping(),
                _FakeDistribution(tmp_path, ["m/__init__.py"]),
            ),
            _FakeEntryPoint(
                "callable",
                "flowforge.capabilities",
                lambda: _manifest("acme.call"),
                _FakeDistribution(tmp_path, ["c/__init__.py"]),
            ),
        ],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert sorted(package.manifest.id for package in packages) == ["acme.call", "acme.map"]


async def test_discover_accepts_object_with_to_mapping(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class _Holder:
        def to_mapping(self) -> dict[str, object]:
            return _manifest("acme.holder").to_mapping()

    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "holder",
                "flowforge.capabilities",
                _Holder(),
                _FakeDistribution(tmp_path, ["h/__init__.py"]),
            )
        ],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert [package.manifest.id for package in packages] == ["acme.holder"]


async def test_discover_skips_invalid_and_broken_entry_points(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "broken",
                "flowforge.capabilities",
                "not-a-manifest",
                _FakeDistribution(tmp_path, ["b/__init__.py"]),
            ),
            _FakeEntryPoint(
                "invalid",
                "flowforge.capabilities",
                {"id": 7},
                _FakeDistribution(tmp_path, ["i/__init__.py"]),
            ),
        ],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert packages == []


async def test_discover_skips_entry_point_without_distribution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_entry_points(
        monkeypatch,
        [_FakeEntryPoint("p1", "flowforge.capabilities", _manifest("acme.one"), None)],
    )
    discovery = EntryPointPluginDiscovery()

    packages = await discovery.discover([str(tmp_path)])

    assert packages == []


async def test_discover_filters_by_configured_group(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "other",
                "other.group",
                _manifest("acme.other"),
                _FakeDistribution(tmp_path, ["o/__init__.py"]),
            )
        ],
    )
    discovery = EntryPointPluginDiscovery(group="other.group")

    packages = await discovery.discover([str(tmp_path)])

    assert [package.manifest.id for package in packages] == ["acme.other"]


async def test_discover_records_the_publishing_distribution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The distribution is the identity a host later launches the plugin by."""
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "p1",
                "flowforge.capabilities",
                _manifest("acme.one"),
                _FakeDistribution(tmp_path, ["p1/__init__.py"], name="acme-plugin"),
            )
        ],
    )

    packages = await EntryPointPluginDiscovery().discover([str(tmp_path)])

    assert [(p.distribution, p.capability_id) for p in packages] == [("acme-plugin", "acme.one")]


async def test_discover_without_directories_scans_every_installed_distribution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An empty directory list means "no restriction", not "trust nothing"."""
    elsewhere = tmp_path.parent / "elsewhere-unrestricted"
    elsewhere.mkdir(exist_ok=True)
    _patch_entry_points(
        monkeypatch,
        [
            _FakeEntryPoint(
                "p1",
                "flowforge.capabilities",
                _manifest("acme.one"),
                _FakeDistribution(elsewhere, ["p1/__init__.py"]),
            )
        ],
    )

    packages = await EntryPointPluginDiscovery().discover([])

    assert [package.manifest.id for package in packages] == ["acme.one"]


def test_capabilities_group_is_an_entry_point_group_not_a_package() -> None:
    assert CAPABILITY_GROUP == "flowforge.capabilities"
    assert importlib.util.find_spec("flowforge.capabilities") is None


def test_no_code_imports_capabilities_as_a_module() -> None:
    src = Path(__file__).resolve().parents[2] / "src"
    pattern = re.compile(r"^\s*(?:import|from)\s+flowforge\.capabilities\b")
    offenders = []
    for path in sorted((src / "flowforge").rglob("*.py")):
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if pattern.match(line):
                offenders.append(f"{path}:{lineno}")
    assert offenders == []
