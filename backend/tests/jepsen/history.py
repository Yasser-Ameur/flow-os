"""The recorded history a checker reads.

A history is a flat, totally ordered log of what clients *observed*, not a
model of what the system did. Each operation appears twice: once when it is
invoked, once when it completes. The gap between the two is where concurrency
lives, and keeping both is what lets a checker reason about operations that
were in flight when a fault landed.

A completion is one of three things, and the third is the point:

``ok``
    The operation definitely took effect.
``fail``
    The operation definitely did not take effect. A checker may treat the
    system as though it was never called.
``info``
    Indeterminate. A timeout, a dropped connection, a killed server. It may
    have taken effect, it may not, and no later observation makes the question
    retroactively answerable.

A checker may assume only the first two. Reading ``info`` as either success or
failure is how a harness proves a guarantee the system does not offer.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from collections.abc import Iterator

OpType = Literal["invoke", "ok", "fail", "info"]


@dataclass(frozen=True, slots=True)
class Op:
    """One entry in the history."""

    index: int
    process: int
    type: OpType
    f: str
    value: Any = None
    at: float = 0.0

    def __str__(self) -> str:
        """Render one line in Jepsen's log shape, for failure messages."""
        return f"{self.index:>4} {self.process:>3} {self.type:<7}{self.f:<12}{self.value!r}"


@dataclass(slots=True)
class Completion:
    """The handle an in-flight operation completes through.

    Its default is ``info``: an operation whose block exits by an unexpected
    route is indeterminate, which is the only safe reading of a client that
    stopped without an answer.
    """

    type: OpType = "info"
    value: Any = None

    def ok(self, value: Any = None) -> None:
        """Record that the operation definitely took effect."""
        self.type, self.value = "ok", value

    def fail(self, value: Any = None) -> None:
        """Record that the operation definitely did not take effect."""
        self.type, self.value = "fail", value

    def info(self, value: Any = None) -> None:
        """Record that the outcome is unknown."""
        self.type, self.value = "info", value


@dataclass(slots=True)
class History:
    """A growing log of invocations and completions."""

    ops: list[Op] = field(default_factory=list)

    @contextmanager
    def attempt(self, process: int, f: str, value: Any = None) -> Iterator[Completion]:
        """Record an invocation, yield its completion handle, record the result.

        An exception escaping the block completes the operation as ``info``
        unless the caller has already said otherwise: a client that raised
        mid-call does not know whether the call landed. Suites that *can* tell
        -- a refusal the server returned deliberately, say -- call ``fail``
        before letting the exception through.
        """
        self._append(process, "invoke", f, value)
        completion = Completion(value=value)
        try:
            yield completion
        finally:
            self._append(process, completion.type, f, completion.value)

    def log(self, process: int, f: str, value: Any = None) -> None:
        """Record a fault or other instantaneous event with no completion."""
        self._append(process, "info", f, value)

    def completed(self, f: str, outcome: OpType) -> list[Op]:
        """Return every completion of ``f`` with the given outcome."""
        return [op for op in self.ops if op.f == f and op.type == outcome]

    def render(self, limit: int = 40) -> str:
        """Render the tail of the history for a failure message."""
        shown = self.ops[-limit:]
        elided = len(self.ops) - len(shown)
        head = f"... {elided} earlier operations elided\n" if elided else ""
        return head + "\n".join(str(op) for op in shown)

    def _append(self, process: int, outcome: OpType, f: str, value: Any) -> None:
        self.ops.append(
            Op(
                index=len(self.ops),
                process=process,
                type=outcome,
                f=f,
                value=value,
                at=time.time(),
            )
        )


__all__ = ["Completion", "History", "Op", "OpType"]
