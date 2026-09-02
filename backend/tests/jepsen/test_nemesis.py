"""Unit tests for the two ``Nemesis`` backends.

Nothing here touches a real server: ``subprocess.run`` is patched throughout,
so these tests assert on the exact command issued, not on any process it
would have reached. That is deliberate -- the suites under
``backend/tests/jepsen`` that actually kill something are the integration
tests this module is a precondition for, not a substitute for them.
"""

from __future__ import annotations

import subprocess
from unittest.mock import patch

import pytest

from jepsen.nemesis import (
    Nemesis,
    controller_available,
    reachability_probe,
    resolve_controller,
)


def _completed(
    returncode: int = 0, stdout: bytes = b"", stderr: bytes = b""
) -> subprocess.CompletedProcess[bytes]:
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


class TestResolveController:
    def test_specific_env_var_wins(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("FLOWOS_TEST_SYSTEMCTL", "wsl -u root --")
        monkeypatch.setenv("FLOWOS_TEST_POSTGRES_CONTROLLER", "docker:flowos-ci-postgres")
        assert resolve_controller("FLOWOS_TEST_POSTGRES_CONTROLLER") == "docker:flowos-ci-postgres"

    def test_falls_back_to_systemctl(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("FLOWOS_TEST_SYSTEMCTL", "none")
        monkeypatch.delenv("FLOWOS_TEST_REDIS_CONTROLLER", raising=False)
        assert resolve_controller("FLOWOS_TEST_REDIS_CONTROLLER") == "none"


class TestControllerAvailable:
    def test_none_is_never_available(self) -> None:
        assert controller_available("none") is False
        assert controller_available("NONE") is False

    def test_docker_form_checks_docker_on_path(self) -> None:
        with patch("jepsen.nemesis.shutil.which", return_value="/usr/bin/docker") as which:
            assert controller_available("docker:flowos-ci-postgres") is True
            which.assert_called_once_with("docker")

    def test_docker_form_unavailable_without_docker(self) -> None:
        with patch("jepsen.nemesis.shutil.which", return_value=None):
            assert controller_available("docker:flowos-ci-postgres") is False

    def test_systemd_form_checks_prefix_head(self) -> None:
        with patch("jepsen.nemesis.shutil.which", return_value="/usr/bin/wsl") as which:
            assert controller_available("wsl -u root --") is True
            which.assert_called_once_with("wsl")


class TestDockerBackend:
    def test_kill_issues_docker_kill_signal_kill(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed()) as run:
            nemesis.kill()
        run.assert_called_once_with(
            ["docker", "kill", "--signal=KILL", "flowos-ci-redis"],
            capture_output=True,
            check=False,
        )

    def test_pause_uses_docker_freezer(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed()) as run:
            nemesis.pause()
        run.assert_called_once_with(
            ["docker", "pause", "flowos-ci-redis"], capture_output=True, check=False
        )

    def test_resume_unpauses_when_actually_paused(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        responses = [_completed(stdout=b"true\n"), _completed()]
        with patch("jepsen.nemesis.subprocess.run", side_effect=responses) as run:
            nemesis.resume()
        assert [call.args[0][1] for call in run.call_args_list] == ["inspect", "unpause"]

    def test_resume_is_a_noop_when_not_paused(self) -> None:
        """Teardown calls resume() unconditionally (see conftest._revive), so
        a container that was only killed -- never paused -- must not error
        out: ``docker unpause`` on a non-paused container is a hard error,
        unlike ``SIGCONT`` on a systemd unit that was never stopped."""
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch(
            "jepsen.nemesis.subprocess.run", return_value=_completed(stdout=b"false\n")
        ) as run:
            nemesis.resume()
        run.assert_called_once_with(
            ["docker", "inspect", "-f", "{{.State.Paused}}", "flowos-ci-redis"],
            capture_output=True,
            check=False,
        )

    def test_start_waits_for_reachability_probe(self) -> None:
        probe_calls = {"n": 0}

        def probe() -> bool:
            probe_calls["n"] += 1
            return probe_calls["n"] >= 3

        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis", reachable=probe)
        with (
            patch("jepsen.nemesis.subprocess.run", return_value=_completed()) as run,
            patch("jepsen.nemesis.time.sleep"),
        ):
            nemesis.start()
        run.assert_called_once_with(
            ["docker", "start", "flowos-ci-redis"], capture_output=True, check=False
        )
        assert probe_calls["n"] == 3

    def test_start_without_probe_does_not_wait(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed()) as run:
            nemesis.start()
        run.assert_called_once()

    def test_start_raises_timeout_if_never_reachable(self) -> None:
        nemesis = Nemesis(
            "redis-server", controller="docker:flowos-ci-redis", reachable=lambda: False
        )
        with (
            patch("jepsen.nemesis.subprocess.run", return_value=_completed()),
            patch("jepsen.nemesis.time.monotonic", side_effect=[0.0, 0.0, 100.0]),
            patch("jepsen.nemesis.time.sleep"),
            pytest.raises(TimeoutError),
        ):
            nemesis.start()

    def test_is_active_reads_docker_inspect_running_state(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch(
            "jepsen.nemesis.subprocess.run", return_value=_completed(stdout=b"true\n")
        ) as run:
            assert nemesis.is_active() is True
        run.assert_called_once_with(
            ["docker", "inspect", "-f", "{{.State.Running}}", "flowos-ci-redis"],
            capture_output=True,
            check=False,
        )

    def test_is_active_false_when_not_running(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed(stdout=b"false\n")):
            assert nemesis.is_active() is False

    def test_failed_docker_command_raises_runtime_error(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        with (
            patch(
                "jepsen.nemesis.subprocess.run",
                return_value=_completed(returncode=1, stderr=b"no such container"),
            ),
            pytest.raises(RuntimeError, match="no such container"),
        ):
            nemesis.kill()

    def test_crash_kills_then_starts_then_waits_active(self) -> None:
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        responses = [_completed(), _completed(), _completed(stdout=b"true\n")]
        with patch("jepsen.nemesis.subprocess.run", side_effect=responses) as run:
            nemesis.crash()
        assert [call.args[0][1] for call in run.call_args_list] == ["kill", "start", "inspect"]

    def test_revive_after_kill_does_not_unpause_a_running_container(self) -> None:
        """Reproduces the CI failure: conftest._revive() calls resume() then,
        if not active, start() -- for a container that was killed (not
        paused), resume() must be a no-op rather than raise, and start()
        must still bring it back."""
        nemesis = Nemesis("redis-server", controller="docker:flowos-ci-redis")
        responses = [
            _completed(stdout=b"false\n"),  # resume(): inspect Paused -> false
            _completed(stdout=b"false\n"),  # is_active(): inspect Running -> false
            _completed(),  # start()
            _completed(stdout=b"true\n"),  # wait_active(): inspect Running -> true
        ]
        with patch("jepsen.nemesis.subprocess.run", side_effect=responses) as run:
            nemesis.resume()
            if not nemesis.is_active():
                nemesis.start()
            nemesis.wait_active()
        assert [call.args[0][1] for call in run.call_args_list] == [
            "inspect",
            "inspect",
            "start",
            "inspect",
        ]


class TestSystemdBackendUnchanged:
    def test_kill_issues_systemctl_kill_sigkill(self) -> None:
        nemesis = Nemesis("redis-server", controller="wsl -u root --")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed()) as run:
            nemesis.kill()
        run.assert_called_once_with(
            ["wsl", "-u", "root", "--", "systemctl", "kill", "-s", "SIGKILL", "redis-server"],
            capture_output=True,
            check=False,
        )

    def test_failed_systemctl_command_raises_runtime_error(self) -> None:
        nemesis = Nemesis("redis-server", controller="wsl -u root --")
        with (
            patch(
                "jepsen.nemesis.subprocess.run",
                return_value=_completed(returncode=1, stderr=b"unit not found"),
            ),
            pytest.raises(RuntimeError, match="unit not found"),
        ):
            nemesis.kill()

    def test_is_active_reads_systemctl_is_active(self) -> None:
        nemesis = Nemesis("redis-server", controller="wsl -u root --")
        with patch("jepsen.nemesis.subprocess.run", return_value=_completed(stdout=b"active\n")):
            assert nemesis.is_active() is True


class TestReachabilityProbe:
    def test_probe_reports_true_when_socket_connects(self) -> None:
        with patch("jepsen.nemesis.socket.create_connection") as create:
            create.return_value.__enter__.return_value = None
            probe = reachability_probe("redis://localhost:6379/0", 6379)
            assert probe() is True

    def test_probe_reports_false_on_connection_error(self) -> None:
        with patch("jepsen.nemesis.socket.create_connection", side_effect=OSError):
            probe = reachability_probe("redis://localhost:6379/0", 6379)
            assert probe() is False
