"""Tests for the ``flowforge plugin`` developer commands.

The scaffold is the first thing a plugin author sees, so the test that matters
most is that what ``init`` writes is genuinely valid — not merely that files
appeared.
"""

from __future__ import annotations

import subprocess
import sys
from typing import TYPE_CHECKING

import pytest

from flowforge.cli import main
from flowforge.cli.plugin import build_parser

if TYPE_CHECKING:
    from pathlib import Path


class TestInit:
    def test_scaffolds_a_complete_package(self, tmp_path: Path) -> None:
        target = tmp_path / "plugin"

        assert main(["plugin", "init", str(target), "--namespace", "acme"]) == 0

        assert (target / "pyproject.toml").is_file()
        assert (target / "src" / "flowos_acme_nodes" / "nodes.py").is_file()
        assert (target / "src" / "flowos_acme_nodes" / "__init__.py").is_file()
        assert (target / "tests" / "test_flowos_acme_nodes.py").is_file()

    def test_the_scaffold_registers_both_entry_point_groups(self, tmp_path: Path) -> None:
        """A package missing either group is invisible to the host."""
        target = tmp_path / "plugin"
        main(["plugin", "init", str(target), "--namespace", "acme"])

        pyproject = (target / "pyproject.toml").read_text(encoding="utf-8")

        assert '[project.entry-points."flowforge.capabilities"]' in pyproject
        assert '[project.entry-points."flowforge.nodes"]' in pyproject
        assert '"acme" = "flowos_acme_nodes:CAPABILITY"' in pyproject

    def test_the_scaffolded_manifest_is_importable_and_valid(self, tmp_path: Path) -> None:
        """The template must satisfy the host's own manifest validation."""
        target = tmp_path / "plugin"
        main(["plugin", "init", str(target), "--namespace", "acme"])

        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json,sys;"
                "sys.path.insert(0, r'" + str(target / "src") + "');"
                "from flowos_acme_nodes import CAPABILITY;"
                "from flowforge_contracts.capability import CapabilityManifest;"
                "from flowforge.application.contracts import validate_manifest;"
                "m=CapabilityManifest.from_mapping(CAPABILITY);"
                "print(json.dumps([v.field for v in validate_manifest(m)]))",
            ],
            capture_output=True,
            text=True,
            check=False,
        )

        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == "[]"

    def test_the_scaffolded_tests_pass_without_installing(self, tmp_path: Path) -> None:
        """The authoring loop is edit -> pytest, not edit -> reinstall -> pytest."""
        target = tmp_path / "plugin"
        main(["plugin", "init", str(target), "--namespace", "acme"])

        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"],
            cwd=target,
            capture_output=True,
            text=True,
            check=False,
        )

        assert result.returncode == 0, result.stdout + result.stderr

    def test_a_dotted_namespace_becomes_a_valid_module_name(self, tmp_path: Path) -> None:
        target = tmp_path / "plugin"
        main(["plugin", "init", str(target), "--namespace", "acme.crm"])

        assert (target / "src" / "flowos_acme_crm_nodes").is_dir()
        pyproject = (target / "pyproject.toml").read_text(encoding="utf-8")
        assert 'name = "flowos-acme-crm-nodes"' in pyproject

    def test_a_non_empty_directory_is_refused_without_force(self, tmp_path: Path) -> None:
        target = tmp_path / "plugin"
        target.mkdir()
        (target / "keep.txt").write_text("mine", encoding="utf-8")

        assert main(["plugin", "init", str(target), "--namespace", "acme"]) == 2
        assert (target / "keep.txt").read_text(encoding="utf-8") == "mine"

    def test_force_writes_into_a_non_empty_directory(self, tmp_path: Path) -> None:
        target = tmp_path / "plugin"
        target.mkdir()
        (target / "keep.txt").write_text("mine", encoding="utf-8")

        assert main(["plugin", "init", str(target), "--namespace", "acme", "--force"]) == 0
        assert (target / "pyproject.toml").is_file()


class TestValidate:
    def test_an_installed_capability_validates(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert main(["plugin", "validate", "flowos.demo"]) == 0
        assert "valid" in capsys.readouterr().out

    def test_an_unknown_target_is_an_error(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert main(["plugin", "validate", "no.such.capability"]) == 2
        assert "no installed capability" in capsys.readouterr().err

    def test_a_manifest_file_can_be_validated_before_installation(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        manifest = tmp_path / "manifest.json"
        manifest.write_text(
            '{"id": "acme", "namespace": "acme", "display_name": "Acme", '
            '"version": "1.0.0", "nodes": [{"node_type": "acme.a", "display_name": "A"}]}',
            encoding="utf-8",
        )

        assert main(["plugin", "validate", str(manifest)]) == 0
        assert "valid" in capsys.readouterr().out

    def test_an_invalid_manifest_reports_every_violation(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Same rules the host applies, surfaced before a deployment hits them."""
        manifest = tmp_path / "manifest.json"
        manifest.write_text(
            '{"id": "acme", "namespace": "acme", "display_name": "Acme", '
            '"version": "1.0.0", "nodes": [{"node_type": "other.a", "display_name": "A"}]}',
            encoding="utf-8",
        )

        assert main(["plugin", "validate", str(manifest)]) == 1
        assert "must start with namespace" in capsys.readouterr().err

    def test_a_manifest_requiring_credentials_without_permission_is_rejected(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        manifest = tmp_path / "manifest.json"
        manifest.write_text(
            '{"id": "acme", "namespace": "acme", "display_name": "Acme", "version": "1.0.0", '
            '"nodes": [{"node_type": "acme.a", "display_name": "A", '
            '"required_credentials": [{"name": "k", "credential_type": "api_key"}]}]}',
            encoding="utf-8",
        )

        assert main(["plugin", "validate", str(manifest)]) == 1
        assert "credentials" in capsys.readouterr().err


class TestInspect:
    def test_shows_what_an_operator_sees(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert main(["plugin", "inspect", "notifly"]) == 0
        out = capsys.readouterr().out

        assert "notifly" in out
        assert "flowos-notifly-nodes" in out
        # Effects and credential scopes are the two things a reviewer needs.
        assert "idempotent" in out
        assert "notifly.api_key" in out
        assert "scopes=value" in out

    def test_reports_the_declared_permissions(self, capsys: pytest.CaptureFixture[str]) -> None:
        main(["plugin", "inspect", "notifly"])
        assert "credentials" in capsys.readouterr().out

    def test_reports_the_runtime_a_plugin_asks_for(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        main(["plugin", "inspect", "flowos.demo"])
        assert "process" in capsys.readouterr().out

    def test_json_output_is_the_raw_manifest(self, capsys: pytest.CaptureFixture[str]) -> None:
        import json

        assert main(["plugin", "inspect", "notifly", "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)

        assert payload["id"] == "notifly"
        assert payload["permissions"] == ["network", "credentials"]

    def test_an_unknown_target_is_an_error(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert main(["plugin", "inspect", "nope"]) == 2
        assert "error" in capsys.readouterr().err


class TestParser:
    def test_every_command_is_registered(self) -> None:
        parser = build_parser()

        for command in ("init", "validate", "inspect"):
            assert parser.parse_args(
                [command, "x"] + (["--namespace", "y"] if command == "init" else [])
            )

    def test_a_missing_command_is_rejected(self) -> None:
        with pytest.raises(SystemExit):
            build_parser().parse_args([])
