# Failure Semantics

> **FlowOS is the runtime; plugins are capabilities.** The runtime owns what
> happens when things go wrong. A plugin declares what it *is*; the runtime
> decides what a lost answer means.

A workflow engine is defined by its failure behaviour more than its success
path. This document is the contract.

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
| `pure` | `core.noop`, `core.constant`, `core.template`, `core.condition`, `core.fail`, `core.delay`, `flowos.demo.*` |
| `read_only` | `mini.google.search`/`suggest`/`stats`, `notifly.poll`, `notifly.preview`, `pulse.broker_info` |
| `idempotent` | `mini.google.crawl`, `notifly.send`, `notifly.cancel`, `pulse.create_topic` |
| `unsafe` | `core.http.request`, `pulse.publish`, `pulse.consume` |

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
mark of emitted events; a resumed run numbers after it. It is written before
each event reaches a subscriber, and persisted with the bound re-stated as the
write's own predicate, so two workers checkpointing one execution cannot move
it backwards. If they could, a resumed run would re-emit ids already in the
stream and a consumer de-duplicating on them would drop real events.

What this does **not** give you: two concurrent runs of one execution both
write execution snapshots, and the later write wins. The side effects are
deduplicated by idempotency key and the ordering mark is monotonic, but the
recorded outcome of a duplicated run is whichever worker finished last.

---

## 10. What this does not solve

* **A node that lies about its effect.** `idempotent` is a declaration; FlowOS
  cannot verify the external service deduplicates.
* **Partial side effects inside one node.** A node that sends two emails and
  dies between them is `UNKNOWN` as a whole; FlowOS has no visibility inside.
* **Reconciliation.** FlowOS surfaces the ambiguity; deciding what actually
  happened is a human or domain-specific task.
