"""A seeded asyncio event loop whose schedule is the thing being generated.

``asyncio`` resumes ready callbacks in FIFO order, which makes a single-process
async system nearly deterministic: run it a thousand times and you observe one
interleaving. That is why the concurrency bugs in it are found by hand-placed
gates rather than by testing -- there is nothing for a test to vary.

:class:`ShuffledLoop` makes the schedule the variable. It permutes the ready
queue with a seeded :class:`random.Random` before each iteration, so the seed
selects an interleaving and re-running the seed replays it exactly. This is the
deterministic-simulation technique FoundationDB, TigerBeetle, and Antithesis
are built on, reduced to the smallest form that works on a stock event loop: a
failing seed is a complete reproducer for the whole interleaving, not for one
instant somebody chose in advance.

What it costs
-------------
``_ready`` and ``_run_once`` are private to :class:`asyncio.BaseEventLoop`.
Nothing in the language guarantees either exists, and a CPython release that
restructures ``BaseEventLoop._run_once`` -- or stops keeping the ready queue in
a ``deque``-like attribute named ``_ready`` -- breaks this module. That is a
real cost and it is paid deliberately: the alternative is a whole custom loop,
which would no longer be testing the loop FlowOS actually runs on.

A reader would notice in one of two ways. Loudly, if the attribute or method
disappears: ``ShuffledLoop`` raises :class:`AttributeError` on construction or
``TypeError`` on the first iteration, and every test in this package errors on
the same line. Quietly, if the shuffle silently stops having an effect --
which is what ``test_seeded_schedules_explore_distinct_orderings`` exists to
catch, and why it asserts on the number of distinct interleavings rather than
merely running clean. A green suite with a dead shuffle would be worse than no
suite, so the exploration check is a test in its own right and not a comment.

Why the tests using it are synchronous
--------------------------------------
``asyncio_mode = "auto"``, so an ``async def`` test is driven by pytest-asyncio
on a loop it owns and constructs. A test needing a *particular* loop therefore
cannot be one: it has to build the loop and drive it. :func:`run_seeded` does
that and nothing else -- it never installs the loop as the process-wide event
loop, so a seeded schedule cannot leak into a neighbouring suite.
"""

from __future__ import annotations

import asyncio
from random import Random
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Coroutine


class ShuffledLoop(asyncio.SelectorEventLoop):
    """A selector loop that resumes ready callbacks in a seeded random order.

    The permutation is applied to the callbacks left ready from the previous
    iteration, before the base implementation polls for I/O and folds in
    expired timers. Coroutines that yield -- every ``await`` that actually
    suspends -- land there, which is what makes an ``await`` point a decision
    the seed controls.
    """

    def __init__(self, seed: int) -> None:
        super().__init__()
        self._rng = Random(seed)

    def _run_once(self) -> None:
        ready = self._ready
        if len(ready) > 1:
            items = list(ready)
            self._rng.shuffle(items)
            ready.clear()
            ready.extend(items)
        super()._run_once()


def run_seeded[T](seed: int, main: Coroutine[Any, Any, T]) -> T:
    """Run ``main`` to completion under the schedule ``seed`` selects."""
    loop = ShuffledLoop(seed)
    try:
        return loop.run_until_complete(main)
    finally:
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.close()
