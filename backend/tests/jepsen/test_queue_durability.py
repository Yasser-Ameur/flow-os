"""Is the queue's delivery guarantee true across a restart?

The claim under test is the queue adapter's own, in the first paragraph of
``flowforge.infrastructure.queue_arq``:

    ``ack`` and ``nack`` map to ARQ's finish/retry paths (removal and
    immediate requeue respectively), so delivery stays at-least-once across
    processes **and restarts**.

At-least-once has a floor: a job that was accepted must be delivered *at
least* once, so losing one entirely breaks the guarantee in the direction
nothing downstream can repair. Duplicate delivery is the contract
(``docs/failure-semantics.md`` section 9) and node idempotency covers it. A
lost job has no cover.

Nothing in FlowOS makes that floor true on its own. The queue is Redis, so the
guarantee is inherited from Redis, and Redis only offers it when it has been
configured to: a stock Debian server keeps RDB snapshots at
``save 3600 1 300 100 60 10000`` and no append-only file, which means an
accepted write can sit in memory alone for the better part of an hour. These
two tests are that sentence, made checkable.

Both run a real workload against a real server, ``SIGKILL`` it mid-flight,
wait for it to come back, and then drain the queue and compare what came out
against what the clients were *told* had been accepted. Neither asserts on a
single call, because the interesting question is not what one enqueue returned
-- it is whether the whole recorded history is consistent with the promise.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from arq.connections import RedisSettings, create_pool
from redis.asyncio import Redis

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId
from flowforge.infrastructure.queue_arq import ArqJobQueue
from jepsen.conftest import requires_redis, wait_for_redis
from jepsen.history import History

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from jepsen.nemesis import Nemesis

pytestmark = [pytest.mark.integration, requires_redis()]

#: Concurrent clients. Concurrency is what lets the kill land between a
#: client's request and its reply, and on the durable test it does: an fsync
#: per enqueue stretches the workload past the fault, and 7 to 36 of the 80
#: operations came back indeterminate across four measured runs. It does not
#: happen on the loss test, where 80 unsynced enqueues finish in about a tenth
#: of a second while issuing the kill takes the better part of one -- there the
#: fault lands after the last acknowledgement, which is all that test needs.
CLIENTS = 8

#: Jobs per client. The whole workload finishes inside a minute, which is below
#: every snapshot point in the stock configuration -- that is the point.
PER_CLIENT = 10

#: Kill once this many enqueues have been acknowledged, tying the fault to the
#: workload's progress rather than to a duration somebody guessed. It bounds
#: when the kill is *issued*, not when the signal lands: the crash goes out
#: through a subprocess, so how much of the workload is still in flight by then
#: is a property of the store's write latency and not of this number.
KILL_AFTER = 20

#: The outside bound on a run, from the first enqueue to the kill -- the minute
#: the jobs-per-client note above is counting on. A save point that could fire
#: inside that window would persist the very writes the loss test needs the
#: server to be holding in memory alone, so that test declines rather than
#: assert a loss the configuration may have prevented.
RUN_SECONDS = 60

#: The process id reserved for the fault injector in the recorded history.
NEMESIS = -1


def _job(job_id: str) -> Job:
    return Job(
        job_id=job_id,
        workflow_id=WorkflowId(uuid4()),
        trigger="manual",
        payload={"n": job_id},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


@pytest.fixture
async def queue(redis_url: str) -> AsyncIterator[ArqJobQueue]:
    """A queue on the real server, with the target database emptied around it."""
    redis = await create_pool(RedisSettings.from_dsn(redis_url))
    await redis.flushdb()
    try:
        yield ArqJobQueue(redis)
    finally:
        await redis.flushdb()
        await redis.aclose(close_connection_pool=True)


@pytest.fixture
async def durable_redis(redis_url: str) -> AsyncIterator[None]:
    """Configure the server to fsync every write, and put it back afterwards.

    ``CONFIG SET`` alone would not survive the restart this suite performs --
    the server would come back reading the file, which still says no -- so the
    change is written through with ``CONFIG REWRITE``, exactly as an operator
    making the guarantee true would have to.

    The workload does not start until ``_await_aof_ready`` returns, which
    matters for the same reason ``CONFIG REWRITE`` does: turning ``appendonly``
    on is not itself durable. See that function for why -- in short, a kill
    landing before its background rewrite commits loses everything written in
    between regardless of ``appendfsync``.
    """
    client: Redis = Redis.from_url(redis_url)
    before = {
        "appendonly": (await client.config_get("appendonly"))["appendonly"],
        "appendfsync": (await client.config_get("appendfsync"))["appendfsync"],
    }
    try:
        await client.config_set("appendfsync", "always")
        await client.config_set("appendonly", "yes")
        await _await_aof_ready(client)
        await client.config_rewrite()
        yield
    finally:
        await client.aclose()
        # Wait before restoring rather than after. If the crash raised before
        # the injector waited for the server, this teardown reaches a dead one,
        # its own restore raises, and ``appendonly yes`` stays in the file the
        # server reads on the way back up -- after which the loss test skips,
        # silently, on this machine forever.
        await wait_for_redis(redis_url)
        restore: Redis = Redis.from_url(redis_url)
        try:
            for name, value in before.items():
                await restore.config_set(name, value)
            await restore.config_rewrite()
        finally:
            await restore.aclose()


async def _await_aof_ready(client: Redis, within: float = 30.0) -> None:
    """Block until the append-only file is actually committed, not merely enabled.

    ``CONFIG SET appendonly yes`` does not write anything durable by itself --
    Redis 7 opens a new incremental AOF and schedules a background rewrite of
    the base file, and only once that rewrite finishes does it commit the
    manifest naming both. Until that commit, what exists on disk is a
    temporary manifest a restart discards outright: a ``SIGKILL`` inside this
    window loses everything written since ``appendonly`` was turned on, fsync
    setting notwithstanding, because there is no manifest yet for the restart
    to find. This is what made ``test_no_acknowledged_enqueue_is_lost...``
    fail with 100% loss the first time this suite ran against a real,
    killable server: the workload started before the rewrite had committed.

    ``aof_rewrite_in_progress`` alone under-covers this: a rewrite Redis has
    accepted but not yet started (because another rewrite was already
    running) reports ``aof_rewrite_scheduled`` instead, and is just as
    uncommitted. All three flags -- enabled, not in progress, not scheduled --
    have to hold before it is safe to say the AOF a restart would load
    actually exists.
    """
    deadline = asyncio.get_running_loop().time() + within
    while asyncio.get_running_loop().time() < deadline:
        info = await client.info("persistence")
        if (
            info["aof_enabled"] == 1
            and info["aof_rewrite_in_progress"] == 0
            and info["aof_rewrite_scheduled"] == 0
        ):
            return
        await asyncio.sleep(0.05)
    raise TimeoutError("redis did not finish committing its append-only file")


async def _enqueue_share(
    queue: ArqJobQueue, history: History, client: int, under_way: asyncio.Event
) -> None:
    """One client's share of the workload, recorded operation by operation.

    A raised exception leaves the operation ``info``: the client asked the
    server to accept a job and never learned whether it did. Reading that as a
    failure is how a harness talks itself into a guarantee -- the job may well
    be in the queue.
    """
    for index in range(PER_CLIENT):
        job_id = f"job-{client}-{index}"
        with history.attempt(client, "enqueue", job_id) as op:
            try:
                await queue.enqueue(_job(job_id))
            except Exception:  # the client did not learn the outcome
                await asyncio.sleep(0.05)
            else:
                op.ok(job_id)
        if len(history.completed("enqueue", "ok")) >= KILL_AFTER:
            under_way.set()


async def _crash_once_accepted(
    nemesis: Nemesis, history: History, redis_url: str, under_way: asyncio.Event
) -> None:
    """Kill the server once the workload is genuinely under way.

    Waiting on a count rather than on a duration keeps the fault inside the
    workload on a slow machine as well as a fast one.
    """
    await under_way.wait()
    history.log(NEMESIS, "kill", nemesis.unit)
    await asyncio.to_thread(nemesis.crash)
    await wait_for_redis(redis_url)
    history.log(NEMESIS, "recovered", nemesis.unit)


def _snapshots_within(save: str, seconds: int, writes: int) -> list[tuple[int, int]]:
    """Return the save points that could fire during a run of this size.

    ``save`` arrives in Redis's own format: alternating seconds and change
    counts. A point fires only when both are reached, so one asking for more
    writes than the workload makes, or more time than the workload takes,
    cannot be what decided the outcome.
    """
    numbers = [int(value) for value in save.split()]
    return [
        (after, changes)
        for after, changes in zip(numbers[::2], numbers[1::2], strict=True)
        if after <= seconds and changes <= writes
    ]


async def _drain(queue: ArqJobQueue) -> set[str]:
    """Claim everything the queue still has, and report which jobs those were.

    Every claim is acknowledged, which is what a worker draining a queue does
    and is also the only thing keeping this loop honest. ``claim`` scans the
    first ``CLAIM_BATCH`` jobs whose visibility window has opened and skips
    those already in progress, and claiming does not move a job's score -- an
    unacknowledged claim stays a candidate. Leave them there and the scan
    eventually returns nothing but in-progress jobs, ``claim`` answers ``None``
    with the queue still full, and the remainder is reported as data loss.
    Measured against a real server: 120 enqueued, 100 drained, 20 jobs that
    were never lost at all.
    """
    delivered: set[str] = set()
    while (job := await queue.claim(visibility_seconds=600)) is not None:
        delivered.add(job.job_id)
        await queue.ack(job)
    return delivered


async def _run_workload(
    queue: ArqJobQueue, nemesis: Nemesis, redis_url: str
) -> tuple[History, set[str], set[str]]:
    """Enqueue under a crash, then report the history, the accepted, the delivered."""
    history = History()
    under_way = asyncio.Event()

    async def clients() -> None:
        """Run every client, and release the fault however the workload ends.

        A workload that never reaches the threshold -- because the server was
        already refusing every write, say -- must not leave the injector
        waiting on a count that will not arrive.
        """
        try:
            await asyncio.gather(
                *(_enqueue_share(queue, history, client, under_way) for client in range(CLIENTS))
            )
        finally:
            under_way.set()

    await asyncio.gather(clients(), _crash_once_accepted(nemesis, history, redis_url, under_way))

    accepted = {op.value for op in history.completed("enqueue", "ok")}
    return history, accepted, await _drain(queue)


async def test_no_acknowledged_enqueue_is_lost_when_redis_fsyncs(
    queue: ArqJobQueue,
    redis_nemesis: Nemesis,
    redis_url: str,
    durable_redis: None,
) -> None:
    """The floor of at-least-once holds across a crash on a durable store.

    Every job the queue told a client it had accepted comes back out after the
    server is killed and restarted. Jobs whose enqueue was indeterminate are
    not required either way: the client was never told they were accepted, and
    at-least-once says nothing about a call that had no answer.
    """
    history, accepted, delivered = await _run_workload(queue, redis_nemesis, redis_url)

    assert accepted, "the workload acknowledged nothing, so it proved nothing"
    lost = sorted(accepted - delivered)
    assert not lost, (
        f"{len(lost)} of {len(accepted)} acknowledged enqueues did not survive the "
        f"restart: {lost[:10]}\n{history.render()}"
    )


async def test_at_least_once_is_only_as_durable_as_the_store_beneath_it(
    queue: ArqJobQueue,
    redis_nemesis: Nemesis,
    redis_url: str,
) -> None:
    """On a Redis not configured to persist, acknowledged jobs are lost outright.

    This is the test that makes the precondition in
    ``flowforge.infrastructure.queue_arq`` load-bearing rather than decorative.
    Delete the sentence naming the configuration and this failure is what the
    documentation would be hiding: the queue answers ``enqueue`` successfully,
    the server dies before any snapshot point, and the job is not merely
    delayed or duplicated -- it is gone, which is the one outcome
    at-least-once promises cannot happen.

    It skips rather than fails against a durable server, because there the
    claim genuinely holds and the test above is the one that says so.
    """
    client: Redis = Redis.from_url(redis_url)
    try:
        persistence = await client.info("persistence")
        save_points = (await client.config_get("save"))["save"]
    finally:
        await client.aclose()
    if persistence["aof_enabled"] == 1:
        pytest.skip("this Redis has an append-only file; the durable case covers it")
    snapshotting = _snapshots_within(save_points, RUN_SECONDS, CLIENTS * PER_CLIENT)
    if snapshotting:
        pytest.skip(
            f"this Redis snapshots inside the run window ({snapshotting}); the "
            "loss this test asserts is the one such a snapshot prevents"
        )

    history, accepted, delivered = await _run_workload(queue, redis_nemesis, redis_url)

    assert accepted, "the workload acknowledged nothing, so it proved nothing"
    lost = sorted(accepted - delivered)
    assert lost, (
        "expected acknowledged enqueues to be lost by a Redis holding them in "
        f"memory alone (save points: {save_points!r}), but all {len(accepted)} "
        f"survived\n{history.render()}"
    )
