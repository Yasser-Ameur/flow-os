"""Real faults, injected into the real server.

A nemesis stops, kills, or freezes the process the suite under test is
talking to. Nothing here monkeypatches a client, raises a synthetic
``ConnectionError``, or swaps in a fake that has been told to misbehave: a
simulated fault proves the handler for a simulated fault, and the failures
worth finding are the ones where the real server behaves differently from the
way the code assumes it does.

The three faults are deliberately the crude ones, because they are the ones
that happen:

``kill``
    ``SIGKILL``. No shutdown hook, no flush, no lease released. Whatever was
    only in memory is gone. This is the fault that tells you what a durability
    claim is actually worth, and it is the one a graceful ``stop`` cannot
    substitute for.
``stop`` / ``start``
    An orderly restart, for separating "the process went away" from "the
    process went away *without warning*".
``pause`` / ``resume``
    ``SIGSTOP`` and ``SIGCONT`` (or, on the Docker backend, the freezer cgroup
    behind ``docker pause``/``docker unpause``). The process is alive and its
    socket is accepting, but nothing behind it is being served: clients block
    rather than being refused. This is what a long GC pause, a swapping host,
    or a saturated disk looks like from outside, and it is the fault that
    makes lease expiry and split brain reachable.

Two controllers can reach the target, chosen by the value of a
``FLOWOS_TEST_*_CONTROLLER`` variable (see ``resolve_controller``):

* a systemd unit, addressed through a prefix -- on a workstation where the
  servers live in WSL, that prefix runs ``systemctl`` inside it as root.
* a Docker container, addressed as ``docker:<container-name>`` -- this is
  what a plain CI runner uses, standing the server up itself rather than
  handing it to GitHub Actions' ``services:``, which cannot be killed from
  inside the job that is using it.

The literal ``none`` means what it always has: no controller is available, so
fault injection cannot run here, however reachable the server itself is.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from collections.abc import Callable

DEFAULT_PREFIX = "wsl -u root --"

#: Prefix identifying the Docker form of a controller value, e.g.
#: ``docker:flowos-ci-postgres``.
DOCKER_PREFIX = "docker:"

# systemd restarts a unit it did not stop on purpose, so a killed server comes
# back on its own; a stopped one has to be started. Either way the suite waits
# on the condition rather than on a duration.
POLL_SECONDS = 0.1

#: Opt-out value for a controller variable: no controller is available, so
#: fault injection cannot run here, however reachable the server itself is.
NO_CONTROLLER = "none"


def systemctl_prefix(controller: str | None = None) -> list[str]:
    """Return the argv prefix that reaches the servers' ``systemctl``."""
    if controller is not None:
        raw = controller
    else:
        raw = os.environ.get("FLOWOS_TEST_SYSTEMCTL", DEFAULT_PREFIX)
    return raw.split()


def resolve_controller(specific_env_var: str) -> str:
    """Resolve one service's controller value.

    Each service (Postgres, Redis) can name its own controller through
    ``FLOWOS_TEST_POSTGRES_CONTROLLER`` / ``FLOWOS_TEST_REDIS_CONTROLLER``.
    CI needs exactly that: both suites run against their own Docker
    container. Absent a service-specific value, ``FLOWOS_TEST_SYSTEMCTL``
    stays the fallback both resolve to, which is what every existing
    workstation and CI invocation already sets.
    """
    fallback = os.environ.get("FLOWOS_TEST_SYSTEMCTL", DEFAULT_PREFIX)
    return os.environ.get(specific_env_var, fallback).strip()


def controller_available(controller: str | None = None) -> bool:
    """Report whether the given controller value can run at all.

    A nemesis shells out to ``systemctl`` (optionally through a prefix such as
    ``wsl -u root --``) or to ``docker``. On a plain CI runner there is no
    ``wsl`` binary, and on a workstation without Docker there is no ``docker``
    -- either way the call would fail with ``FileNotFoundError`` -- in setup
    *and* in the revive-on-teardown path -- rather than the clean skip a
    missing precondition should produce. Check for that before constructing a
    ``Nemesis`` at all: the literal ``"none"`` opts out explicitly, a
    ``docker:<name>`` value needs ``docker`` on ``PATH``, and otherwise the
    prefix's first token (``wsl``, or ``systemctl`` itself with no prefix) has
    to resolve on ``PATH``.
    """
    if controller is not None:
        raw = controller
    else:
        raw = os.environ.get("FLOWOS_TEST_SYSTEMCTL", DEFAULT_PREFIX)
    raw = raw.strip()
    if raw.lower() == NO_CONTROLLER:
        return False
    if raw.startswith(DOCKER_PREFIX):
        return shutil.which("docker") is not None
    prefix = raw.split()
    return bool(prefix) and shutil.which(prefix[0]) is not None


def _port_reachable(url: str, default_port: int, timeout: float = 0.5) -> bool:
    """Minimal reachability probe: is something answering the socket at all.

    Duplicated (deliberately small) from the private ``_reachable`` in
    ``jepsen/conftest.py`` rather than imported: that helper exists to decide
    whether a *suite* should collect, which pulls in pytest: this module
    shells out to ``systemctl``/``docker`` and should not need pytest to do
    it. Keep the two in sync if the probe logic ever changes.
    """
    parsed = urlparse(url)
    try:
        with socket.create_connection(
            (parsed.hostname or "localhost", parsed.port or default_port), timeout=timeout
        ):
            return True
    except OSError:
        return False


def reachability_probe(url: str, default_port: int) -> Callable[[], bool]:
    """Build a zero-argument probe a ``Nemesis`` can poll during revive."""

    def probe() -> bool:
        return _port_reachable(url, default_port)

    return probe


@dataclass(frozen=True, slots=True)
class Nemesis:
    """Injects process-level faults into one systemd unit or Docker container."""

    unit: str
    controller: str = field(
        default_factory=lambda: os.environ.get("FLOWOS_TEST_SYSTEMCTL", DEFAULT_PREFIX)
    )
    #: Optional readiness probe, polled after a Docker container is started
    #: back up. A running container is not the same as an accepting server --
    #: postgres and redis both take a moment after the process starts before
    #: they answer -- so this is the check that actually matters for revive.
    #: Unset on the systemd backend, where callers already do this themselves
    #: with a real client round trip (see ``jepsen/conftest.py``'s
    #: ``wait_for_redis``).
    reachable: Callable[[], bool] | None = None

    def kill(self) -> None:
        """``SIGKILL`` the unit's main process, losing anything unflushed."""
        if self._is_docker:
            self._docker("kill", "--signal=KILL", self._container)
        else:
            self._systemctl("kill", "-s", "SIGKILL", self.unit)

    def crash(self) -> None:
        """``SIGKILL`` the unit and make sure it comes back.

        Whether a killed unit restarts itself is a property of the unit file,
        not of the fault -- ``redis-server`` here is ``Restart=always`` and
        ``postgresql@16-main`` is ``Restart=no`` -- so this asks for a start
        either way. ``systemctl start`` on a unit systemd has already revived
        succeeds and does nothing, which is what makes one crash helper
        correct for both. A Docker container never restarts itself after
        ``kill --signal=KILL``, so the explicit ``start`` is load-bearing
        there.
        """
        self.kill()
        self.start()
        self.wait_active()

    def stop(self) -> None:
        """Shut the unit down in an orderly way."""
        if self._is_docker:
            self._docker("stop", self._container)
        else:
            self._systemctl("stop", self.unit)

    def start(self) -> None:
        """Start the unit, waiting for it to actually answer if we can check."""
        if self._is_docker:
            self._docker("start", self._container)
            if self.reachable is not None:
                self._wait_reachable()
        else:
            self._systemctl("start", self.unit)

    def pause(self) -> None:
        """Freeze the unit: alive, listening, serving nothing.

        ``SIGSTOP`` on the systemd backend; the freezer-cgroup-backed
        ``docker pause`` on the Docker backend, which is the closest real
        analogue for a running container.
        """
        if self._is_docker:
            self._docker("pause", self._container)
        else:
            self._systemctl("kill", "-s", "SIGSTOP", "--kill-whom=all", self.unit)

    def resume(self) -> None:
        """Thaw a paused unit: ``SIGCONT``, or ``docker unpause``.

        Idempotent, because teardown calls this unconditionally regardless of
        which fault a test actually injected (see ``_revive`` in
        ``conftest.py``). Sending ``SIGCONT`` to a process nobody stopped
        succeeds trivially, but ``docker unpause`` on a container Docker does
        not consider paused is a hard error -- so the Docker backend checks
        first and only unpauses a container that is actually paused.
        """
        if self._is_docker:
            if self._is_paused():
                self._docker("unpause", self._container)
        else:
            self._systemctl("kill", "-s", "SIGCONT", "--kill-whom=all", self.unit)

    def _is_paused(self) -> bool:
        out = self._docker("inspect", "-f", "{{.State.Paused}}", self._container, check=False)
        return out.strip() == "true"

    def is_active(self) -> bool:
        """Report whether the controller currently considers the unit running."""
        if self._is_docker:
            out = self._docker("inspect", "-f", "{{.State.Running}}", self._container, check=False)
            return out.strip() == "true"
        return self._systemctl("is-active", self.unit, check=False).strip() == "active"

    def wait_active(self, timeout: float = 30.0) -> None:
        """Block until the controller reports the unit active.

        Being active is necessary but not sufficient -- the controller knows
        the process exists, not that it is answering -- so callers follow this
        with a real round trip from a real client.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.is_active():
                return
            time.sleep(POLL_SECONDS)
        raise TimeoutError(f"{self.unit} did not become active within {timeout}s")

    @property
    def _is_docker(self) -> bool:
        return self.controller.strip().startswith(DOCKER_PREFIX)

    @property
    def _container(self) -> str:
        return self.controller.strip()[len(DOCKER_PREFIX) :]

    def _wait_reachable(self, timeout: float = 30.0) -> None:
        assert self.reachable is not None
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.reachable():
                return
            time.sleep(POLL_SECONDS)
        raise TimeoutError(f"{self.unit} did not become reachable within {timeout}s")

    def _docker(self, *args: str, check: bool = True) -> str:
        completed = subprocess.run(
            ["docker", *args],
            capture_output=True,
            check=False,
        )
        out = completed.stdout.decode("utf-8", "replace")
        if check and completed.returncode != 0:
            err = completed.stderr.decode("utf-8", "replace")
            raise RuntimeError(f"docker {' '.join(args)} failed: {err.strip() or out.strip()}")
        return out

    def _systemctl(self, *args: str, check: bool = True) -> str:
        completed = subprocess.run(
            [*systemctl_prefix(self.controller), "systemctl", *args],
            capture_output=True,
            check=False,
        )
        # wsl.exe hands back UTF-16 with an embedded NUL per character, which
        # decodes to something that compares equal to nothing at all.
        out = completed.stdout.replace(b"\x00", b"").decode("utf-8", "replace")
        if check and completed.returncode != 0:
            err = completed.stderr.replace(b"\x00", b"").decode("utf-8", "replace")
            raise RuntimeError(f"systemctl {' '.join(args)} failed: {err.strip() or out.strip()}")
        return out


__all__ = [
    "Nemesis",
    "controller_available",
    "reachability_probe",
    "resolve_controller",
    "systemctl_prefix",
]
