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
    ``SIGSTOP`` and ``SIGCONT``. The process is alive and its socket is
    accepting, but nothing behind it is being served: clients block rather
    than being refused. This is what a long GC pause, a swapping host, or a
    saturated disk looks like from outside, and it is the fault that makes
    lease expiry and split brain reachable.

Services are addressed through systemd, so the command is the same one an
operator would type. ``FLOWOS_TEST_SYSTEMCTL`` holds the prefix used to reach
it -- on this workstation the servers live in WSL, so the default runs
``systemctl`` inside it as root.
"""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass

DEFAULT_PREFIX = "wsl -u root --"

# systemd restarts a unit it did not stop on purpose, so a killed server comes
# back on its own; a stopped one has to be started. Either way the suite waits
# on the condition rather than on a duration.
POLL_SECONDS = 0.1


def systemctl_prefix() -> list[str]:
    """Return the argv prefix that reaches the servers' ``systemctl``."""
    return os.environ.get("FLOWOS_TEST_SYSTEMCTL", DEFAULT_PREFIX).split()


@dataclass(frozen=True, slots=True)
class Nemesis:
    """Injects process-level faults into one systemd unit."""

    unit: str

    def kill(self) -> None:
        """``SIGKILL`` the unit's main process, losing anything unflushed."""
        self._run("kill", "-s", "SIGKILL", self.unit)

    def crash(self) -> None:
        """``SIGKILL`` the unit and make sure it comes back.

        Whether a killed unit restarts itself is a property of the unit file,
        not of the fault -- ``redis-server`` here is ``Restart=always`` and
        ``postgresql@16-main`` is ``Restart=no`` -- so this asks for a start
        either way. ``systemctl start`` on a unit systemd has already revived
        succeeds and does nothing, which is what makes one crash helper
        correct for both.
        """
        self.kill()
        self.start()
        self.wait_active()

    def stop(self) -> None:
        """Shut the unit down in an orderly way."""
        self._run("stop", self.unit)

    def start(self) -> None:
        """Start the unit."""
        self._run("start", self.unit)

    def pause(self) -> None:
        """``SIGSTOP`` the unit: alive, listening, serving nothing."""
        self._run("kill", "-s", "SIGSTOP", "--kill-whom=all", self.unit)

    def resume(self) -> None:
        """``SIGCONT`` the unit."""
        self._run("kill", "-s", "SIGCONT", "--kill-whom=all", self.unit)

    def is_active(self) -> bool:
        """Report whether systemd currently considers the unit running."""
        return self._run("is-active", self.unit, check=False).strip() == "active"

    def wait_active(self, timeout: float = 30.0) -> None:
        """Block until systemd reports the unit active.

        Being active is necessary but not sufficient -- systemd knows the
        process exists, not that it is answering -- so callers follow this
        with a real round trip from a real client.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.is_active():
                return
            time.sleep(POLL_SECONDS)
        raise TimeoutError(f"{self.unit} did not become active within {timeout}s")

    def _run(self, *args: str, check: bool = True) -> str:
        completed = subprocess.run(
            [*systemctl_prefix(), "systemctl", *args],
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


__all__ = ["Nemesis", "systemctl_prefix"]
