# Failure Semantics

> **FlowOS is the runtime; plugins are capabilities.** The runtime owns what
> happens when things go wrong. A plugin declares what it *is*; the runtime
> decides what a lost answer means.

A workflow engine is defined by its failure behaviour more than its success
path. This document is the contract.

## The guarantee, in one sentence

> FlowOS delivers each **job** **at-least-once**, ordered **per
> `delivery_id`**, deduplicated by **`<execution_id>[#<iteration>]:<node_id>`**
> at **the external service each node calls**, visible to readers as
> **read-your-writes** on the `executions` row, and on ambiguity reports
> **`UNKNOWN`** rather than guessing.

Every slot is narrower than the words make it sound, and the narrowness is the
contract:

* **Ordered per `delivery_id`, not per `execution_id`.** Duplicate delivery
  puts two live publishers on one execution, each numbering from its own
  counter, so ordering ids repeat across them and read in arrival order they
  go backwards (§9).
* **The dedup boundary is outside FlowOS.** FlowOS supplies the key and
  guarantees its shape; the service the node calls is what has to honour it,
  and FlowOS cannot verify that it does (§5, §10).
* **At-least-once is inherited from Redis, not supplied by FlowOS.** The floor
  holds exactly as far as the store beneath it has been configured to hold it
  (§9).
* **Read-your-writes is visibility, not ownership.** It assumes one primary
  and no read replicas — adding a replica behind that read path silently
  downgrades this slot to eventual — and it never promised that the value you
  read back is the one that lasts. `status`, `started_at`, `finished_at` and
  `error` are written with no predicate but the row's identity, so a duplicate
  delivery still holding a `RUNNING` snapshot puts a finished execution back
  into `RUNNING` and erases its completion time (§9,
  `backend/tests/jepsen/test_execution_visibility.py`).
* **The ordering slot covers `execution.*` only.** `job.*` events describe the
  claim rather than the execution's stream, and the scheduler publishes them
  without a `schedule_sequence` at all, so there is nothing to order them by
  but arrival (§9).

---

## 1. The distinction that matters

| The node… | Status | Retried? |
|---|---|---|
| returned success | `succeeded` | — |
| returned a failure | `failed` | yes, per the retry policy |
| exceeded its attempt timeout before dispatch | `timed_out` | yes |
| exceeded its attempt timeout after dispatch | depends on effect | see below |
| never answered (process died, transport closed) | depends on effect | see below |
| was cancelled | `cancelled` | no |

**A reported failure is not the same as a lost answer.** When a node returns
`NodeResult.failure(...)` it is *asserting* what happened; the work did not
silently succeed behind the runtime's back, so retrying is ordinary.

When the answer is lost — the plugin process died, the transport closed, the
request timed out with a request already on the wire — the work may have
completed, half-completed, or never started. Retrying then can send a second
notification, take a second payment, publish a second message. FlowOS refuses
to guess.

---

## 2. `NodeStatus.UNKNOWN`

A node whose outcome was lost, and whose declared effect makes repetition
unsafe, ends as `UNKNOWN` with `ErrorKind.INDETERMINATE`.

`UNKNOWN` is **terminal**:

* the retry policy is not consulted — one attempt was made, and that is all;
* the execution fails, surfacing the ambiguity to a human;
* a **resume does not re-run it**, because resume would otherwise be a back
  door to the exact duplicate the status prevents;
* the batch never checkpoints, so there is no clean frontier to resume from.

An operator seeing `UNKNOWN` must treat the node's external side effect as
*possibly applied* and reconcile against the external system.

---

## 3. Node effects

A node declares what it does to the outside world. This is the only input the
runtime needs to resolve the ambiguity above.

| Effect | Meaning | Lost answer |
|---|---|---|
| `pure` | No I/O; output depends only on input | retried |
| `read_only` | Reads external state, changes nothing | retried |
| `idempotent` | Changes state, but the service absorbs a repeat carrying the same idempotency key | retried |
| `unsafe` | Changes state with no deduplication | **`UNKNOWN`, not retried** |

```python
manifest = NodeManifest(
    node_type="acme.charge",
    display_name="Charge card",
    effect=NodeEffect.UNSAFE,   # the default; say something else only if true
)
```

`unsafe` is the default, and an unrecognized effect from a newer plugin
degrades to `unsafe`. An author who has not thought about retry safety cannot
accidentally opt into duplicate side effects, and a host cannot read "I do not
understand this node" as "safe to run twice".

Declaring `idempotent` is a promise about the **external service**, not about
your code. Declare it when the service genuinely deduplicates — an API that
honours `Idempotency-Key`, an upsert on a stable id.

### Per-node override

A node type declares itself conservatively because it cannot know how it will
be used: `core.http.request` cannot tell a `GET` from a `POST` at registration
time. A workflow author who knows the specific use says so on the node:

```python
Node(id=NodeId("fetch"), node_type="core.http.request", name="Fetch",
     effect=NodeEffect.READ_ONLY)   # this one is a GET
```

The override wins; absent one, the node type's declaration applies.

### How the shipped nodes are classified

| Effect | Nodes |
|---|---|
| `pure` | `core.noop`, `core.constant`, `core.template`, `core.condition`, `core.fail`, `core.delay`, `core.set`, `flowos.demo.*` |
| `read_only` | `mini.google.search`/`suggest`/`stats`, `notifly.poll`, `notifly.preview`, `pulse.broker_info` |
| `idempotent` | `mini.google.crawl`, `notifly.send`, `notifly.cancel`, `pulse.create_topic` |
| `unsafe` | `core.http.request`, `core.email.smtp`, `pulse.publish`, `pulse.consume` |

`pulse.publish` is `unsafe` because Pulse does not deduplicate on `event_id`;
`pulse.consume` because it commits a consumer cursor. Being honest about those
two is the point of the whole model.

---

## 4. Dispatch and timeouts

A per-attempt timeout means different things either side of dispatch:

* **before dispatch** — credentials are still resolving, or an admission slot
  is still being awaited. Nothing external was touched, so the timeout is a
  clean `timed_out` and always retryable, whatever the effect.
* **after dispatch** — the request is in the node's (or a remote service's)
  hands. For an `unsafe` node this is indeterminate.

Without that distinction the runtime would have to treat every timeout as
ambiguous and would strand runs that provably did nothing.

An `oauth2_client_credentials` credential adds one more thing that happens
"before dispatch": the access token is cached in-process, keyed by credential
id, and reused until it is within 30 seconds of the issuer's `expires_in` (or
for 60 seconds when the issuer omits `expires_in`). There is no proactive
revocation — FlowOS has no way to learn that a token was revoked out of band.
If the issuer revokes a cached token early, the node's HTTP call fails with
whatever the downstream service returns for an invalid token; the next
resolution after the cache entry expires re-exchanges the client id/secret for
a fresh token, so the workflow recovers on its own without operator action.

An `oauth2_authorization_code` credential's access token is refreshed the same
way "before dispatch": within 30 seconds of `expires_at` (or already past it),
resolution refreshes via the stored `refresh_token` before the node ever
dispatches. Unlike the client-credentials grant, a failed refresh has no
fallback — there is no client id/secret to fall back to re-exchanging from
scratch, only the refresh token itself. A failed refresh (non-2xx, network
error, malformed body) surfaces as `CredentialResolutionError` at
node-resolution time, naming the credential, so the timeout/retry classification
above still applies: nothing was dispatched, so it is a clean, retryable
failure, not an indeterminate one. If the provider revokes the refresh token
(the user revoked app access, the token rotated out from under FlowOS, etc.)
every subsequent refresh attempt fails the same way — the credential
effectively needs re-authorization via `POST
/credentials/{id}/oauth2/authorize` again, since FlowOS has no way to detect
revocation other than by the refresh call failing.

---

## 5. Identity and idempotency

See `docs/observability.md` for the full identifier convention. The rule that
governs retries:

```
correlation_id = idempotency_key = "<execution_id>:<node_id>"            # iteration 1
correlation_id = idempotency_key = "<execution_id>#<iteration>:<node_id>" # iteration 2+
```

* Includes `execution_id`, so a **retry** of the same node reuses the key and a
  well-behaved service replays instead of re-applying.
* Includes `node_id`, so **two different nodes** in one run stay distinct.
  Keying on the execution alone is a real bug: a workflow with two
  `notifly.send` nodes would have the second silently suppressed as a replay.
* Includes `iteration`, so **two passes of a loop body** stay distinct. This is
  the same bug one level down: a `notifly.send` inside a loop that runs five
  times is five intended notifications, not one notification retried four
  times. Without the iteration the last four are suppressed as replays and the
  run reports success having sent one.
* Excludes `attempt`, which is the only identifier that changes on retry.

The iteration widens the **execution** half of the key rather than the node
half. A `node_id` is a free-form authored string, so appending to it would let
a node literally named `send#2` collide with iteration 2 of a node named
`send`; an `execution_id` is a UUID and can contain neither `#` nor `:`, so the
split point is unambiguous. Iteration 1 keeps the historical two-part form,
which means workflows without loops — and any key an external service has
already stored against them — are unaffected by this rule.

Both hosting modes carry it: `iteration` travels in the plugin protocol's
`execute` request and is omitted from the wire when it is `1`, so a host or
plugin that predates the field behaves exactly as before.

---

## 6. Plugin crashes

A crash is an operational event, not a verdict.

```
READY ──crash──► BACKOFF ──delay──► INITIALIZING ──► READY
                    │                     │
                    └── budget spent ─────┴──► FAILED
```

* The capability is **unbound the moment the crash is noticed**, so nothing is
  dispatched into a dead process while the supervisor decides.
* Restart uses bounded exponential backoff with jitter.
* The budget counts **consecutive** failures — crashes without a stable run in
  between. A plugin that hiccups monthly never exhausts it; one that crashes
  every start is given up on as a crash loop.
* A restart that succeeds but cannot be re-bound is **stopped again**, never
  left running and unreachable.
* `RestartPolicy(enabled=False)` makes a crash terminal, for deployments where
  an external supervisor owns recovery.

Executions in flight when the process died raise `IndeterminateOutcomeError`,
so they follow §2 rather than being counted as failures.

---

## 7. Loops that do not converge

A bounded loop stops for one of two opposite reasons.

| Outcome | Event | Meaning |
|---|---|---|
| The feedback condition went false | `loop.exited` | The loop reached what it was iterating toward. |
| `max_iterations` ran out with the condition still true | `loop.exhausted` | The loop was cut off part-way. |

Downstream nodes receive the loop's last value either way, and they cannot
tell the two apart from that value alone. A poll that never became ready and
a poll that became ready both hand on "the newest thing I saw".

`LoopPolicy.on_exhaustion` decides what the second case means:

- `continue` (default) — carry on with the last value. This is the historical
  behaviour and is right for loops that are *sampling* rather than converging.
- `fail` — fail the execution with `ErrorKind.CONFIGURATION`. This is right
  for any loop iterating *toward* something: a retry-until-ready poll, a
  convergence step, a paginating fetch.

```json
{"id": "check-again", "source": "check", "target": "fetch",
 "condition": "output.ready == false",
 "loop": {"max_iterations": 20, "on_exhaustion": "fail"}}
```

The default is `continue` so existing workflows keep their behaviour, but a
loop whose condition expresses "not done yet" almost always wants `fail`.

---

## 8. Bounding time, not just iterations

`max_iterations` bounds how many times a loop runs. It does not bound how long
that takes. A loop declaring `max_iterations: 1000` over nodes with the default
60-second attempt timeout is inside every per-node budget and can still occupy
a worker for most of a day.

`Workflow.max_duration_seconds` bounds the run itself:

```json
{"name": "nightly-sync", "max_duration_seconds": 900, "nodes": [], "edges": []}
```

- It is measured from the start of a **run attempt**, like a node timeout, so a
  job that waited in a queue is not instantly over budget when it resumes.
- It is checked at batch boundaries and between loop iterations, where nothing
  is in flight, so no work is abandoned mid-attempt.
- A node already running when the deadline passes is still bounded by its own
  timeout. Worst-case overshoot is therefore one node attempt, not unbounded.
- Breaching it fails the execution with `ErrorKind.TIMEOUT`.

Omitting it leaves the run unbounded, which is the historical behaviour.

---

## 9. Delivery, duplicate runs, and ordering

Job delivery is **at-least-once**. A job claimed but never acknowledged, or
whose visibility window elapses, becomes claimable again. A run that outlives
its window is therefore executed twice, concurrently, under the *same*
`execution_id`. That is the contract, not a fault: the queue bounds duplication
and node idempotency (§3, §5) is what makes it safe.

**At-least-once is inherited from the store, not supplied by FlowOS.** The
guarantee has a floor — a job that was accepted is delivered *at least* once —
and FlowOS holds no copy of the job with which to keep that floor on its own.
Redis is where the job is, so the floor is exactly as durable as Redis has been
configured to be. Against a stock Debian server, which keeps RDB snapshots and
no append-only file, killing the process mid-workload loses about a third of
the acknowledged enqueues; every client had been told its job was accepted, and
none of them saw an error, because the crash landed after the reply. Deploy
Redis with `appendonly yes` and `appendfsync always` to have the floor hold
across a crash. Anything weaker is a deliberate bound on how much acknowledged
work a restart may discard, and it should be written down as one.
`backend/tests/jepsen/test_queue_durability.py` measures both cases against a
real server.

Three properties keep the duplicate from becoming corruption.

**A claim is fenced.** Every claim mints a lease, carried on the returned job.
`ack` and `nack` are honoured only while that lease is current, and report
whether they were applied. Without the fence a stalled worker's late `ack`
deletes the job the new owner is still running — and if that owner then dies,
the job is gone, which would make the at-least-once promise above false. A
stalled `nack` is refused for the mirror-image reason: it would strip a live
lease and unhide a job mid-run.

**Losing a lease is reported.** A refused `ack`/`nack` publishes
`job.lease_lost`. The duplicate execution already happened; the event is what
stops it happening invisibly. In practice it means `visibility_seconds` is
shorter than the work it covers.

**Ordering ids never regress.** `schedule_sequence` is the durable high-water
mark of emitted events; a run numbers after it — a resumed one, and a
redelivered one, which restarts the execution rather than resuming it and
would otherwise number from zero over ids the first delivery already used. It
is written before each event reaches a subscriber, and persisted with the
bound re-stated as the write's own predicate, so it cannot move backwards.

**The fence follows the claim, not the execution id.** Everything downstream
of the queue addresses a run by `execution_id`, which names *which* run and
never *whose claim of it*. `JobQueue.owns` asks whether a claim is still the
current one, and the scheduler fences on it:

* **Cancellation.** `Scheduler.cancel`, the in-process fast path described
  under "Cancelling a run" below, refuses a run whose claim this worker no
  longer holds. Accepting one would stop work nobody is waiting on while the
  run that owns the job continues, and answer the caller as though the
  execution had been cancelled. The durable path (`request_cancel`) needs no
  such fence: it never touches a claim, only the row's own status.
* **Checkpoints.** A worker stops writing the execution's durable frontier
  once its claim is gone. It cannot be preempted — its node is in someone
  else's hands — so it finishes its own work, and the loss is reported once as
  `job.lease_lost` when its acknowledgment is refused.

Sequence order is *not* ownership. The ordering mark is monotone, so a store
enforcing it refuses whichever writer is behind — and a stale worker that
started earlier is simply ahead. A higher `schedule_sequence` is not a claim
to the job, which is why the fence is the lease and not the number.

**A terminal execution is history.** The scheduler's lifecycle snapshots
(`pending` on submit, `failed` on a configuration error) are written for a
*job* and address the execution the job names — for a resume, one that has
already finished. They leave a terminal status alone; the `job.failed` event
is the report, because it is the job that failed.

### What the ordering guarantee actually covers

`schedule_sequence` is dense, unique, and strictly increasing **within one
delivery**, and nowhere wider. Duplicate delivery puts two live publishers on
one `execution_id`, each numbering from its own counter, so ids repeat across
them and read in arrival order they go backwards. Merging them would mean
allocating every id through the shared store.

Every event therefore carries `delivery_id`, the run that published it: one
per claim, shared by that run's `job.*` and `execution.*` events, and
preserved through persisted history. Address an event by `event_id`, or order
one publisher's stream by `(delivery_id, schedule_sequence)`. De-duplicating
on `(execution_id, schedule_sequence)` drops real events. `job.*` events carry
no ordering id at all: they describe the claim, not the execution's stream.

### What this does not give you

Two concurrent runs of one execution both write execution snapshots, and the
later write wins. The side effects are deduplicated by idempotency key, the
ordering mark is monotonic, and the durable frontier is fenced — but the
recorded *outcome* of a duplicated run is whichever worker finished last.

### Cancelling a run

Cancellation is durable. `POST /executions/{id}/cancel` on a `pending` or
`running` execution calls `ExecutionRepository.request_cancel`, which stamps
`cancel_requested_at` on the row itself through a compare-and-swap on
`status` (`PENDING`/`RUNNING` only), independent of whether this process,
some other replica, or no worker at all currently holds the job's claim.
`202` means the request was durably recorded, not that a worker is running
it right now: a job still queued gets cancelled the moment it is next
claimed, and a job whose worker died mid-run gets cancelled when it is
redelivered, without ever running its workflow again (see "Redelivery after
the flag is set" below). `409` now covers only what is actually
irreversible: the execution already reached a terminal status. The route
still tries `scheduler.cancel` afterward as a fast path, purely so a worker
that happens to be running the job right now aborts its in-flight attempt
immediately instead of waiting for the next flag check, but the response
never depends on that fast path landing.

Two mechanisms honour the flag, at the two points where the scheduler and
executor already have a natural check-in:

* On claim, before the workflow is even compiled, the scheduler reads the
  row. If `cancel_requested_at` is set, the job is acknowledged and the
  execution is recorded `CANCELLED` without running a single node.
* While running, the executor checks the flag through a small callback the
  scheduler passes in, at the same batch and loop-iteration boundaries
  `max_duration_seconds` is checked (see below): nothing is in flight there,
  so checking costs one repository read rather than interrupting every node
  attempt. The bound matches the timeout's own: the worst-case overshoot is
  one node attempt, on whichever process is running it. A caller wanting an
  attempt already in flight to abort immediately, rather than at the next
  boundary, gets that from the fast path above, not from this guarantee.

`202` means the request was durably accepted, not that the run has stopped:
a node already running when the flag is checked finishes that attempt
(bounded as above), and a run that was already finishing may complete first
regardless.

#### Redelivery after the flag is set

A job redelivered after `cancel_requested_at` was stamped, because its
worker died or its visibility window elapsed, does not resume and does not
re-run the workflow: the claim-time check above sees the flag before
compiling anything and concludes the execution `CANCELLED` on the spot. That
is what makes the guarantee hold across a worker's death, not only across
replicas of a live worker: the flag lives on the row, which every delivery
reads before doing any work, so no delivery of a cancelled execution ever
reaches a node. `cancel_requested_at` is cleared the moment the execution
reaches a terminal status, mirroring `resume_deadline`/`resume_token`, so a
stale flag never outlives the run it named.

A `paused` execution needs none of this; see "Cancelling a paused run needs
no worker" below, unchanged by the above.

Inside a plugin, cancellation is scoped to one node operation
(`correlation_id`), not to the execution. A node attempt is usually cancelled
by its own timeout, and the siblings of a parallel batch run in the same
plugin under the same `execution_id`; cancelling by execution would fail the
whole batch. A whole-execution cancellation still reaches every node, because
the executor cancels each attempt in turn.

#### Cancelling a paused run needs no worker

The durable-flag mechanism above is for `pending` and `running` executions,
which have a job a worker will eventually claim; a `paused` execution has no
such job. A run suspended by
`core.wait` (see [pause and resume](#pause-and-resume)) is not "in flight"
anywhere; it is a row sitting in storage waiting for
`POST /executions/{id}/resume`. Cancelling it is therefore handled entirely at
the API layer, with the same compare-and-swap the resume route uses to fence
itself: `PAUSED` -> `CANCELLED` on the executions row, succeeding for exactly
one caller. There is nothing cooperative about it and nothing to wait for,
which is also why it answers `202` synchronously rather than merely
requesting a stop. A resume racing this cancel loses the compare-and-swap on
its own side (`PAUSED` -> `PENDING`) and answers `409 not_paused`, the same as
if it had arrived after the cancel completed.

---

## Pause and resume

`core.wait` pauses a run for an external decision (see
[the engine guide](engine.md#pause-and-resume)). The promise a resume makes is
narrower than "continue the run":

* **A resume answers one specific pause.** It is refused — a `configuration`
  error, `409 not_paused` at the REST layer — for any execution whose stored
  status is not `paused` at request time: still running, already finished, or
  already resumed. This is deliberate, not incidental: a resume payload is a
  decision, and applying it to a run that already moved on would silently
  answer a question nobody is asking any more.
* **A second resume of an already-resumed run is refused.** Once the first
  resume's job has run, the execution is no longer `paused`, so a second
  `POST .../resume` gets `409 not_paused` rather than re-applying (or
  double-applying) a decision.
* **The fence is a compare-and-swap on the row, not a read-then-write.**
  Reading the stored status and then enqueueing a job is not enough on its
  own: the checkpoint a resume applies its payload against does not change
  until a resume actually *runs*, so two `POST .../resume` calls arriving
  before either job is claimed would otherwise both read the same stale
  `paused` checkpoint and both apply the payload -- a genuine double
  execution, not merely a duplicated read. The resume route instead performs
  `ExecutionRepository.transition(execution_id, expected=PAUSED,
  to=PENDING)`, an atomic `UPDATE ... WHERE status = 'paused'`; only one
  concurrent caller's update can match the row, so only one gets `202` and
  the rest get `409 not_paused` immediately, before anything is enqueued.
  `Scheduler._run_job` repeats the same compare-and-swap
  (`_claim_resume`, `PENDING`/`PAUSED` -> `RUNNING`) immediately before
  applying the payload, so a job that reaches the scheduler despite losing
  the race at the API layer -- enqueued directly, or redelivered -- still
  cannot apply a payload the row no longer says is waiting for one; it fails
  its own delivery with `job.failed` instead. Cancelling a paused run (see
  above) uses the identical mechanism (`PAUSED` -> `CANCELLED`), so a resume
  racing a cancel loses whichever of the two compare-and-swaps runs second.
* **The payload is not validated against anything the node declared.**
  `core.wait` has no schema for the answer beyond "a JSON object"; a workflow
  author who wants a shape checked reads it downstream (`core.condition`, a
  template) and fails there.
* **Existing crash-resume is unaffected.** A checkpoint with no waiting node
  resumes exactly as before this feature existed: the original inputs are
  restored, and any payload posted with `resume_from` is ignored. Only a
  checkpoint whose frontier has a `WAITING` node treats the posted payload as
  that node's answer.
* **A wait deadline expiring races the same fence, not a new one.**
  `WaitDeadlineSweeper` claims an expired pause with the identical
  `transition(PAUSED -> PENDING)` the resume route uses, so an operator's
  `POST .../resume` and the sweeper noticing the deadline pass at the same
  moment resolve exactly like two concurrent resumes: one compare-and-swap
  wins, the other gets `409 not_paused` (the operator's request) or silently
  skips this tick (a losing sweeper, or a second sweeper replica). Whichever
  won decides the outcome — an operator's real answer if they won, `output:
  {}` or a `TIMEOUT` failure if the sweeper won — never both.
* **The resume token is a second, narrower credential, not a second fence.**
  `X-FlowOS-Resume-Token` authenticates a caller in place of a JWT; it does
  not bypass any of the above. A request presenting it still has to win the
  same `PAUSED -> PENDING` compare-and-swap to actually resume, and the token
  itself is cleared the instant the row leaves `PAUSED` — by a resume, a
  timeout, or a cancel, whichever gets there first — so a token captured from
  an old notification cannot be replayed once the wait it named is over. A
  wrong token, a missing token, or a token presented for an execution that
  is not currently `paused` are all the same `401` — a stored token exists
  only while `paused`, so "not paused" and "no valid token to check against"
  collapse into one answer on this path. The unauthenticated path is rate
  limited by client IP like `POST /webhooks/{workflow_id}`, so guessing
  tokens is bounded the same way guessing webhook secrets is.

## 10. What this does not solve

* **A node that lies about its effect.** `idempotent` is a declaration; FlowOS
  cannot verify the external service deduplicates.
* **Partial side effects inside one node.** A node that sends two emails and
  dies between them is `UNKNOWN` as a whole; FlowOS has no visibility inside.
* **Reconciliation.** FlowOS surfaces the ambiguity; deciding what actually
  happened is a human or domain-specific task.
* **An in-flight node attempt stopping before it finishes.** The durable
  cancel flag (see "Cancelling a run" above) is checked at batch and
  loop-iteration boundaries, not inside an attempt, so a node already running
  when it is set still gets to finish that attempt; only the fast path
  (`scheduler.cancel`, when this process happens to hold the claim) aborts
  one already in flight.
* **The production database, under concurrency, in five of six adapters.**
  `config.py` documents PostgreSQL for production, and `audit`, `credentials`,
  `executions`, `users` and `workflows` are concurrency-tested only against
  in-memory SQLite on a `StaticPool` — one connection, so every write is
  serialised. The concurrency §9 is about cannot appear there: the store that
  would have to refuse a second writer is never asked to. `checkpoints` is the
  exception, covered against a real PostgreSQL by
  `backend/tests/jepsen/test_checkpoint_monotonicity.py`; that suite also
  writes an `executions` row through `SqlExecutionRepository`, but as one
  sequential `save` seeding the row it attacks, never as two writers racing.
  It exists because the defect it found was invisible to the SQLite suite —
  which is the reason to read this bullet as a live risk rather than a to-do.
* **Durability the store beneath it does not have.** At-least-once is
  inherited from Redis (§9), and FlowOS neither checks the server's
  persistence settings at startup nor reports them. A deployment that has not
  configured Redis to persist is running a weaker delivery guarantee than this
  document describes, and nothing in FlowOS will say so.
* **A generated model of the whole lifecycle.** The queue's ownership algebra
  is property-tested against an independent shadow model
  (`test_queue_ownership_model.py`): its state is small, its operations are
  total, and its invariants are absolute. The execution lifecycle is not, and
  deliberately so; there is still no shadow model of it.

  What is no longer missing is the generation. The lifecycle's interesting
  interleavings happen *inside* `await` points — a checkpoint landing between
  an event's ordering write and its subscribers, a lease elapsing while a node
  is in a plugin's hands — so a generated sequence of *commands* cannot reach
  them, but a generated *schedule* can. `backend/tests/simulation/` permutes
  the event loop's ready queue under a seed and checks the ordering guarantee
  across 48 of them; a seed there replays a whole interleaving exactly, which
  is a more complete reproducer than the hand-placed gates elsewhere, not a
  flakier one. What remains unsolved is the model: those runs check invariants
  this document states, not agreement with an independent implementation of
  what the lifecycle should do.

## 11. Rate limiting across replicas

The login and webhook endpoints are throttled through the `RateLimiter` port
(`application/ports.py`). `SlidingWindowRateLimiter`
(`infrastructure/rate_limit.py`) keeps its budget in an in-process deque, so
it is correct for a single replica but not for the deployment that §10
already describes, where N API replicas sit behind a load balancer, each
enforcing the documented limit independently, letting a caller through N
times over. Wiring that picks Redis when it is configured swaps in
`RedisRateLimiter`, which keeps the count in a
`flowos:ratelimit:{key}:{window_start}` key shared by every replica pointed
at the same Redis, using one MULTI/EXEC pipeline of INCR plus EXPIRE per
call.

That algorithm is a fixed window, not the in-memory limiter's sliding one, so
a caller can spend its full budget in the last instant of one window and its
full budget again in the first instant of the next, admitting up to
`2 * limit` requests across the boundary even though neither window alone
went over. This is a known, accepted property of the tradeoff, not a bug.

`RedisRateLimiter` fails closed. If Redis is unreachable or the pipeline
raises, `allow` logs a warning and returns `False` rather than falling back to
allowing the request. Login and webhook ingestion are exactly the endpoints
where an unbounded flood on top of a broken dependency is worse than an
outage that visibly denies requests, so the failure mode here is the loud
one, not the silent one.

## 12. Outbound network security (SSRF)

Every outbound request a workflow can trigger — `core.http.request`, the
declarative connectors, OAuth2 client-credentials/authorization-code token
exchange, and `core.email.smtp` — targets a URL or host that came from
workflow or credential configuration, so all of them are candidates for
server-side request forgery: tricking the runtime into reaching a service it
should never see (a cloud metadata endpoint, an internal admin panel, the
database's own port on loopback).

**The guarantee.** A literal address in the URL/host is checked immediately
(`infrastructure/ssrf_guard.assert_safe_url`): loopback, link-local, private,
reserved, multicast, and unspecified addresses are refused, as is an obvious
`localhost` spelling. That alone is not the guard against the interesting
attack, DNS rebinding: a hostname that resolves to a public address at
validation time and a private one a few milliseconds later, when the HTTP
client re-resolves it to actually connect. `infrastructure/ssrf_guard.resolve_pinned_address`
closes that gap by doing the one resolution that matters — `getaddrinfo` over
both address families, with *every* returned address checked, not just the
one used — and `infrastructure/http_client.HostPinningTransport` (wired in by
`http_client.resolve_transport`/`send_request`, and by
`application/oauth2.py`'s token exchange) rewrites the outgoing request's
target to that validated address directly, so nothing downstream gets a
second chance to resolve the hostname to something else. The `Host` header
and the TLS `sni_hostname` extension still carry the original hostname, so
virtual hosting and certificate verification are unaffected — only the
socket's destination is pinned. `core.email.smtp` applies the same
resolve-then-pin step itself (smtplib has no transport seam to hook), passing
`smtplib.SMTP` the resolved address while restoring the original hostname
onto the client before STARTTLS, for the same certificate-verification
reason. An operator-configured allowlist (`FLOWOS_SMTP_ALLOWED_HOSTS`, a
connector's own `host_allowlist`) exempts a named host from the
private-range refusal without exempting it from resolution and pinning —
an allowlisted internal host is reachable, but still only at the address
that was actually checked.

**Residual gaps**, named rather than silently accepted:

* **TOCTOU within the pin's own lifetime is not zero, only much narrower.**
  The resolved address is valid *as of the resolution call*; a DNS record
  with a very short TTL could in principle change between resolution and the
  TCP handshake a few milliseconds later. This is the same residual window
  every "resolve, then connect to that address" mitigation has (short of the
  OS itself supporting a resolve-and-connect-atomically primitive), and it is
  a few milliseconds of race instead of an attacker-controlled window with no
  time pressure at all.
* **A redirect response is never followed for a pinned request** (`httpx`'s
  default, `follow_redirects=False`, which nothing here overrides) — so a
  3xx from an otherwise-allowed host cannot be used to hop to a second,
  unvalidated one. A caller that *wants* redirects therefore does not get
  them; this trades a feature for closing that hop cleanly rather than
  re-validating and re-pinning a second target.
* **A hostname that resolves to a public address the operator still
  considers sensitive is not refused.** The guard's notion of "non-public"
  is RFC 1918/loopback/link-local/multicast/reserved space, not an
  operator's private threat model of "our own public IP range." Anything
  more specific is what the connector/SMTP allowlists exist to *add*
  restriction against, not what this guard subtracts from.
* **A proxy or NAT between FlowOS and the target address is invisible to
  this guard.** Pinning fixes what FlowOS itself connects to; it says
  nothing about a network path that silently redirects a public IP to an
  internal one further downstream.
