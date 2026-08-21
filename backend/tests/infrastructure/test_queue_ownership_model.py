"""A generated model of the queue's ownership algebra.

Most of this repository's concurrency tests are deterministic orchestrations:
a specific interleave, driven by gates and an elapsed visibility window,
written because a specific hypothesis needed attacking. They are precise, and
they are also only as imaginative as whoever wrote them.

The queue's ownership rules are small enough to state completely, which makes
them worth generating against. The state is a set of claimable jobs, at most
one live claim per job, and a lease that dies with its window; the operations
are total -- ``ack`` on a stale claim is a defined no-op, not an error -- and
the invariants are absolute rather than probabilistic.

What makes this worth more than a random walk is the shadow model. It tracks
ownership independently and predicts every answer *before* asking, so the
implementation is checked against a separate account of the rules rather than
against itself. Asking the queue whether an ``ack`` should have been honoured
and then asking it to honour it would agree in exactly the cases that matter
least: a fence that has stopped fencing is self-consistently wrong.

The wider execution lifecycle is deliberately not modelled; see
``docs/failure-semantics.md`` for the reasoning. Its interesting interleavings
happen inside ``await`` points rather than between whole operations, so a
sequence of generated commands cannot reach them, and the deterministic
orchestrations that do reach them would be traded for something flakier and
less specific.

Only the in-memory adapter is driven. ``test_queue_lease_identity.py`` is
written against the port and parameterised over both adapters, so the algebra
proved here is the algebra both implement.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, TypeVar
from uuid import uuid4

from hypothesis import settings
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, precondition, rule

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId
from flowforge.infrastructure.jobs import MemoryJobQueue

if TYPE_CHECKING:
    from collections.abc import Coroutine

T = TypeVar("T")

MAX_JOBS = 4
"""Small enough that generated sequences revisit the same job, which is the point."""


class QueueOwnership(RuleBasedStateMachine):
    """Drives a real queue and an independent account of what it should do."""

    claims = Bundle("claims")

    def __init__(self) -> None:
        super().__init__()
        self._loop = asyncio.new_event_loop()
        self.queue = MemoryJobQueue()
        #: Shadow: jobs that are claimable right now.
        self.claimable: set[str] = set()
        #: Shadow: job id -> the lease of the claim that currently owns it.
        self.owner: dict[str, str] = {}
        #: Shadow: jobs whose acknowledgment was honoured; these never return.
        self.acknowledged: set[str] = set()
        self.next_id = 0

    def _run(self, awaitable: Coroutine[object, object, T]) -> T:
        return self._loop.run_until_complete(awaitable)

    def teardown(self) -> None:
        self._loop.close()

    def _expected_owner(self, claim: Job) -> bool:
        """What the rules say about this claim, worked out without asking."""
        return claim.lease is not None and self.owner.get(claim.job_id) == claim.lease

    # -- operations ------------------------------------------------------

    @precondition(lambda self: self.next_id < MAX_JOBS)
    @rule()
    def enqueue(self) -> None:
        self.next_id += 1
        job = Job(job_id=f"job-{self.next_id}", workflow_id=WorkflowId(uuid4()))
        self._run(self.queue.enqueue(job))
        self.claimable.add(job.job_id)

    @rule(target=claims)
    def claim(self) -> Job | None:
        claimed = self._run(self.queue.claim(visibility_seconds=60))
        if not self.claimable:
            assert claimed is None, (
                f"the queue handed out {claimed.job_id if claimed else None} with nothing claimable"
            )
            return None
        assert claimed is not None, f"nothing was handed out while {self.claimable} was claimable"
        assert claimed.job_id in self.claimable, (
            f"{claimed.job_id} was handed out while it was not claimable"
        )
        assert claimed.lease is not None, "a claim was handed out with no lease"
        assert claimed.lease not in self.owner.values(), "a lease was minted twice"
        self.claimable.discard(claimed.job_id)
        self.owner[claimed.job_id] = claimed.lease
        return claimed

    @rule()
    def elapse_every_window(self) -> None:
        """What the passage of time does to every live claim at once.

        Driving time rather than waiting for it is what keeps a generated
        sequence deterministic: the same commands always mean the same thing.
        """
        past = datetime.now(UTC) - timedelta(seconds=1)
        self.queue._claims = {
            job_id: (job, past) for job_id, (job, _) in self.queue._claims.items()
        }
        self.claimable.update(self.owner)
        self.owner.clear()

    @rule(claim=claims)
    def ack(self, claim: Job | None) -> None:
        if claim is None:
            return
        expected = self._expected_owner(claim)
        assert self._run(self.queue.owns(claim)) is expected, (
            f"owns() disagreed with the rules for {claim.job_id}"
        )
        applied = self._run(self.queue.ack(claim))
        assert applied is expected, (
            f"ack() was {'honoured' if applied else 'refused'} for {claim.job_id} "
            f"when the rules say the presenter {'does' if expected else 'does not'} own it"
        )
        if applied:
            del self.owner[claim.job_id]
            self.acknowledged.add(claim.job_id)

    @rule(claim=claims)
    def nack(self, claim: Job | None) -> None:
        if claim is None:
            return
        expected = self._expected_owner(claim)
        applied = self._run(self.queue.nack(claim))
        assert applied is expected, (
            f"nack() was {'honoured' if applied else 'refused'} for {claim.job_id} "
            f"when the rules say the presenter {'does' if expected else 'does not'} own it"
        )
        if applied:
            del self.owner[claim.job_id]
            self.claimable.add(claim.job_id)

    # -- invariants ------------------------------------------------------

    @invariant()
    def the_queue_holds_exactly_what_the_rules_say(self) -> None:
        """Nothing lost, nothing resurrected, nothing owned twice.

        The at-least-once contract in one line: a job that was never
        acknowledged is still somewhere it can be delivered from, and one that
        was is gone.
        """
        held = set(self.queue._claims)
        pending = {job.job_id for job in self.queue._pending}
        assert held | pending == self.claimable | set(self.owner), (
            f"the queue holds {sorted(held | pending)} but the rules say "
            f"{sorted(self.claimable | set(self.owner))}"
        )
        assert not self.acknowledged & (held | pending), (
            f"acknowledged jobs came back: {sorted(self.acknowledged & (held | pending))}"
        )


TestQueueOwnership = QueueOwnership.TestCase
TestQueueOwnership.settings = settings(
    max_examples=200,
    stateful_step_count=30,
    deadline=None,
)
