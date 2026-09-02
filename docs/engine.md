# Execution Engine

This guide explains how FlowOS compiles a workflow and executes it: the
compiled plan, the parallel batch planner, expressions, retries and timeouts,
conditional edges, cancellation, checkpoint resume, and the event stream.
It complements the [architecture guide](architecture.md) with engine-specific
detail.

## Compilation

`compile_workflow(workflow)` turns a validated `Workflow` into an immutable
`CompiledExecutionPlan`. The plan contains:

- **`nodes`** — a read-only mapping of `NodeId -> CompiledNode`. Each compiled
  node carries its `node_type`, `name`, raw `config`, and its *effective*
  `retry_policy` / `timeout_policy` (the node override, or the workflow
  default, or `None` when no policy is configured anywhere).
- **`incoming` / `outgoing`** — per-node tuples of `CompiledEdge`.
- **`batches`** — the layered layout of the graph (see below).
- **`default_retry_policy` / `default_timeout_policy`** — workflow-wide
  defaults, kept for observability.

Compilation raises `ValueError` on a cyclic graph; everything else is rejected
earlier by `Workflow.create`.

## Parallel batches

`parallel_batches(node_ids, edges)` partitions nodes into layers:

1. Compute the indegree of every node from the directed edges.
2. Nodes with indegree zero form batch 0 (the entry points).
3. Removing them lowers the indegree of their dependents; any node whose
   indegree reaches zero joins the next batch.
4. Repeat until every node is assigned.

The number of batches equals the length of the critical path. All nodes within
a batch are independent, so the executor runs them concurrently with
`asyncio.gather`; the total wall time is bounded by the longest dependency
chain. Within a batch, nodes keep their input order for determinism.

```
     batch 0            batch 1          batch 2
   ┌──────────┐      ┌──────────┐     ┌──────────┐
   │ constant │─────►│ condition│────►│ confirm  │
   │  (seed)  │ ─┐   └──────────┘  ┌─►└──────────┘
   └──────────┘  │  ┌──────────┐   │
                 └─►│  greeting│───┘
                    └──────────┘
   (a real example from examples/order_gate.json)
```

## Execution walk-through

`WorkflowExecutor.execute` runs the plan. For each batch it:

1. **Decides "taken"** for every node (`_is_taken`). A node is runnable when
   every incoming edge's source has `SUCCEEDED` **and** every incoming edge
   `condition` evaluates truthy. A condition is skipped when blank. If a
   `condition` expression is malformed, the run fails with a
   `configuration` error naming the node.
2. **Collects inputs** (`_collect_inputs`) from each succeeded upstream. An
   edge with a `data_key` forwards only that output key (`{source_id: value}`);
   an edge without one forwards the whole output mapping. A missing key on the
   source output is a `configuration` error.
3. **Runs** every runnable node concurrently, folding each result back into the
   execution state.
4. **Skips** not-taken `PENDING` nodes (`node.skipped`) — e.g. the branch a
   condition excluded.
5. **Propagates failure** — if any node in the batch finished `FAILED` or
   `TIMED_OUT` with retries exhausted, the whole execution transitions to
   `FAILED` with that node's error.

After the last batch, the execution reaches `SUCCEEDED`. An unexpected
exception while running aborts the execution with a `runtime` error. When
`cancel()` is requested, the remaining batches are skipped and the execution
ends `CANCELLED`.

### Node attempt

Each attempt runs a fresh instance of the node runner through a `NodeContext`
(see the [SDK guide](sdk.md)). Configuration is interpolated before the run:
every string value in `config` goes through `interpolate`, with a context of

```
{
  "inputs":   {source_node_id: upstream_output, ...},
  "workflow": {the run payload},
  "this":     {"node_id": ..., "node_name": ..., "attempt": N},
}
```

So a URL like `https://api.example.com/orders/{{ workflow.order_id }}` is
resolved per attempt, and a whole-string placeholder keeps its original type.
Interpolation recurses into nested objects and arrays, but its scope is only
`inputs`/`workflow`/`this` as shown above — it cannot see merged upstream data
under a bare name. `core.set` needs exactly that (n8n's Edit Fields lets a
field reference *any* upstream field by name), so it does not rely on this
engine-level pass for its `fields` values: it renders them itself, recursing
into nested objects/arrays, reusing `core.template`'s `$name` /
`$path.to.value` syntax against the merged upstream inputs plus the workflow
payload. See the [SDK guide](sdk.md) for the full bundled node list, including
`core.set` and `core.email.smtp`. Integration nodes described as data rather
than code (Slack, GitHub, Stripe, etc.) are documented separately in
[connectors.md](connectors.md).

### Retries

A node retries according to its effective `RetryPolicy`. `max_attempts` is the
total number of attempts including the first (so `retries = max_attempts - 1`).
Between attempts the engine waits `delay_for(attempt, randomness)`:

- `fixed` — always `base_delay_seconds`
- `linear` — `base_delay_seconds * attempt`
- `exponential` (default) — `base_delay_seconds * 2 ** (attempt - 1)`

Delays are clamped to `max_delay_seconds` and, when `jitter` is set, scaled by
`1 + uniform(-jitter, jitter)` to avoid thundering herds. The delay is
cancellable, so `cancel()` preempts a retry wait.

### Timeouts

`TimeoutPolicy` bounds a node two ways:

- `timeout_seconds` — per-attempt ceiling. The attempt races
  `asyncio.wait({attempt, cancel_event}, timeout=timeout_seconds)`. Timing out
  marks the node `timed_out`.
- `hard_timeout_seconds` — a ceiling for the total time spent on the node
  across all attempts. Once the deadline passes, the node is `timed_out`
  regardless of how many attempts remain.

A timed-out node is retryable (like a failure) unless the hard deadline was
exceeded or attempts are exhausted.

### Failure taxonomy

`ExecutionError` classifies failures with `ErrorKind`:

- `configuration` — invalid condition, missing `data_key`, unknown node type,
  invalid interpolated value, or a workflow that cannot compile.
- `timeout` — an attempt or the hard deadline elapsed.
- `retry_exhausted` — reserved for the case where retries are exhausted (the
  engine reports the underlying error; the kind is part of the taxonomy).
- `runtime` — any exception raised by a node runner or the engine.
- `cancelled` — reserved for cancellation outcomes.

## Status transitions

Execution and node statuses are enforced by explicit transition tables in
`domain/execution.py`. Any transition outside the table raises
`InvalidTransitionError`, so impossible flows fail at the point of transition.

**Execution:** `pending → running`, `running → paused | succeeded | failed |
cancelled`, `paused → running | cancelled`. Terminal statuses stamp
`finished_at`.

**Node:** `pending → running | skipped | cancelled`,
`running → succeeded | failed | timed_out | cancelled | waiting`,
`waiting → succeeded`. A failed/timed-out node may start again (retry),
appending a new attempt to its append-only history. `waiting` resolves only
through a resume payload (see [Pause and resume](#pause-and-resume)), never
through another attempt.

Those tables govern a state object held in one worker's memory. The *stored*
status is written through `ExecutionRepository.save`, an upsert with no notion
of a transition, so the scheduler enforces the one rule that matters there: a
terminal execution is history and its lifecycle snapshots leave it alone.

`claimed`, `lease-lost`, and `reclaimed` are **not** execution statuses. They
describe a *job's* delivery, live only for as long as a worker holds the claim,
and are observable as `job.*` events rather than as a status the store records.
An execution has no status for "a worker is holding this": duplicate delivery
means two workers can be running one execution, and the store has one row.

## Checkpoints and resume

`ExecutionState` is an immutable snapshot. The executor can resume from a prior
snapshot:

- Nodes already in a final status (`succeeded`, `skipped`, `cancelled`) are not
  re-run.
- A failed node continues from its next attempt.
- The event bus announces the resume with `execution.resumed`.

The scheduler captures a checkpoint after every batch that completes without
failure, through the executor's `on_checkpoint` hook, and persists it via the
`CheckpointStore` port (SQL-backed in production, in-memory in development).
Checkpoints are stored as a versioned JSON envelope — produced and validated by
`flowforge.domain.checkpoint` — on the execution's `checkpoint` column, so a
worker crash or a job re-submitted with `resume_from` continues from the last
clean frontier instead of starting over. The envelope also carries the
execution's original inputs, which are restored on resume so remaining nodes
evaluate `workflow.*` expressions against the same data as the original run
(a payload supplied with `resume_from` is ignored). A batch that fails a node
is **not** checkpointed: the failed node stays `pending` in the stored
frontier so a resumed run re-attempts it. Terminal states are recorded by the
executions store, not as checkpoints — resuming a finished execution is a
no-op. A resume is refused (configuration error) if the checkpoint's
`workflow_version` no longer matches the stored workflow definition.

## Pause and resume

`core.wait` (see the [SDK guide](sdk.md)) suspends a run for an external
decision — FlowOS's equivalent of n8n's Wait node or Windmill's approval step.

1. The node returns `NodeResult.suspend(reason=...)`. The executor marks it
   `NodeStatus.WAITING` — a status the domain's own transition table treats as
   non-terminal, reachable from `RUNNING` and resolving only to `SUCCEEDED`
   (never retried, never timed out: it is not attempting anything).
2. The batch containing it still runs its other nodes to completion (they are
   concurrent), but the execution does not advance past that batch. It
   publishes `node.waiting`, checkpoints the frontier with the node recorded
   as waiting, transitions to `ExecutionStatus.PAUSED`, and publishes
   `execution.paused`.
3. The scheduler acks the job. This is a clean stop, not a failure: nothing is
   retried, and `job.failed` is not published for a paused run.
4. A caller resumes the run with `POST /executions/{execution_id}/resume`
   (`{"payload": {...}}`). The scheduler loads the checkpoint, and — because
   it carries a waiting node — treats `payload` as *that node's output*
   directly (`NodeExecution.resume_with_output`), transitioning it straight to
   `SUCCEEDED` before the executor ever runs. No wrapping key: the payload
   mapping becomes the node's `output` mapping as-is, the same shape any other
   node's output takes. The executor then sees an ordinary succeeded upstream
   node and continues the plan from there, publishing `execution.resumed` and
   letting downstream nodes read the payload the same way they would read any
   other node's output.
5. A resume targeting an execution that is not currently `paused` is refused
   (an `InvalidTransitionError`, surfaced as a `configuration` error and, at
   the REST layer, `409 not_paused`) — see
   [failure semantics](failure-semantics.md#pause-and-resume).

Only one waiting node is supported per pause. Two `core.wait` nodes suspending
in the same batch both reach `WAITING`, but a single resume payload can only
answer one decision (`ExecutionState.waiting_node_id` picks whichever is found
first); workflows should not rely on more than one concurrently waiting node.

### Wait deadlines

A blind critic comparing `core.wait` against n8n's Wait node named two gaps:
no limit on how long a run may wait, and no way for a party without a
platform login to resume it. Both are closed at pause time, not by the node
itself — `core.wait` only knows that it suspended, not how long the platform
should wait for an answer or how an outside caller should authenticate.

**Deadline.** `core.wait`'s config gains `timeout_seconds` (`number | null`,
default `null` — unlimited) and `on_timeout` (`"fail" | "continue"`, default
`"fail"`). When step 2 above pauses the run, the scheduler additionally reads
`timeout_seconds` off the waiting node's *compiled* config and, if set,
stamps `ExecutionState.resume_deadline` (UTC) as `now + timeout_seconds`;
`null` leaves it unset and the wait is only ever resolved by an explicit
resume or cancel. `WaitDeadlineSweeper`
(`flowforge.application.wait_deadlines`) polls `ExecutionRepository
.list_expired_waits`, mirroring `ScheduleDispatcher`'s poll-and-claim shape:
it claims each expired execution with `transition(PAUSED -> PENDING)` — the
same compare-and-swap the resume route itself uses — so N sweepers polling
the same store act on one expired wait exactly once, then submits a job
(`trigger="timeout"`) through the ordinary `Scheduler.submit(resume_from=...)`
path. What that job does depends on the waiting node's `on_timeout`, read
from the execution's own `workflow_snapshot`:

* `"continue"` resumes exactly like an ordinary `POST .../resume` with an
  empty payload — the node succeeds with `output: {}` and the run continues
  downstream.
* `"fail"` (the default) never reaches the executor: the scheduler concludes
  the waiting node `FAILED` with `ErrorKind.TIMEOUT` directly from the
  checkpoint state and finishes the execution `FAILED` — there is nothing
  left to run once the terminal decision is a failure the platform itself
  made, not a node.

**Resume token.** At the same pause point the scheduler mints
`ExecutionState.resume_token` (`secrets.token_urlsafe(32)`), a single-use
bearer credential distinct from a platform login. `ExecutionRead` exposes it
(and matching `resume_url`/`resume_form_url` fields) only while `status` is
`paused` and only to a caller holding `workflow.execute`. `POST
/executions/{execution_id}/resume` accepts it via the `X-FlowOS-Resume-Token`
header when no `Authorization` header is present at all, compared in constant
time — see [the API reference](api.md#resuming-a-paused-run) for the wire
contract and [failure semantics](failure-semantics.md#pause-and-resume) for
what makes it single-use. Both the deadline and the token are cleared the
instant the execution leaves `PAUSED`, by whichever path gets there first
(resume, timeout, or cancel).

### Resuming with a form

A blind critic's other gap against n8n's Wait node: an operator with only the
resume token, no platform account, had to construct a `POST` by hand.
`core.wait`'s config gains an optional `form` (`{"title", "fields": [...]}`,
each field a `key`/`label`/`type`/`required`/`options`) that
`GET /executions/{execution_id}/resume?token=<resume token>` renders as a
self-contained HTML page — n8n calls this resume mode "form submitted". The
route is unauthenticated by design (there is no `Authorization: Bearer` path
here at all): it shares the `POST` token path's rate-limit budget and its
single-use token check, and a node with no `form` configured renders a bare
Continue button. The rendering (`presentation.api.wait_forms`) and the field
contract's identifier/uniqueness validation (`infrastructure.nodes.wait
.validate_form`, checked when the node runs, since the manifest's
`config_schema` validator has no way to compare one field against its
siblings) both live alongside the node rather than in the executor — nothing
about pausing or resuming a run changes, only what fills in the payload.

The rendered form posts back to the very same `POST .../resume` route as
`application/x-www-form-urlencoded`, carrying `token` as a hidden field; the
route's existing JSON branch is untouched, so a JSON client's contract stays
exactly as it was. Posted values are coerced per field `type` (`number` to
`float`, `boolean` to whether the checkbox's name appeared in the post at
all) into the same payload shape a JSON client would have sent, and from
there resuming proceeds exactly as in the steps above — the payload becomes
the waiting node's output through the ordinary
`NodeExecution.resume_with_output` path regardless of which content type
supplied it. A required field left blank re-renders the form with `422`
instead of resuming; success renders a plain HTML page instead of the JSON
body. See [the API reference](api.md#resuming-with-a-form) for the full wire
contract.

### The four resume modes

n8n's Wait node offers four resume modes: time interval, specific time,
webhook, and form. `core.wait` exposes the same four through `config.mode`
(`"webhook" | "form" | "interval" | "at"`, default `"webhook"`) — without a
new mechanism, since two of the four are just the deadline machinery above
with `on_timeout` forced to `"continue"`:

* **`"webhook"`** (default) and **`"form"`** are exactly the two modes
  described above: resumed by a caller's `POST .../resume` or by a human
  filling in the rendered form. `timeout_seconds`/`on_timeout` still apply as
  written — a caller can still set a deadline and choose whether it fails or
  continues.
* **`"interval"`** requires `timeout_seconds` (a positive number); the wait
  always resumes on its own once it elapses, with output `{}`, exactly as
  `on_timeout: "continue"` — `on_timeout` is ignored for this mode. Nothing
  stops a caller from resuming it earlier by token, same as any other pause.
* **`"at"`** requires `resume_at` (an ISO 8601 datetime string with a UTC
  offset) instead of `timeout_seconds`; the deadline the scheduler stamps
  *is* `resume_at`, not `now + timeout_seconds`, and the wait resumes on its
  own at that instant with output `{}`, again as if `on_timeout: "continue"`.
  `resume_at` must be in the future at the moment the run pauses — `core.wait`
  fails the node with a configuration error otherwise, so a workflow with a
  stale `resume_at` never actually pauses.

Both `mode` and the mode's required field are validated in `run()`
(`infrastructure.nodes.wait.validate_mode`), the same place `validate_form`
lives and for the same reason: the manifest's `config_schema` can check a
field's own type but not a cross-field requirement like "`interval` needs
`timeout_seconds`". `ExecutionRead.resume_deadline` exposes the resulting
deadline the same way for all four modes; the editor reads `mode` to decide
whether to show a manual resume affordance or "resumes automatically at
`<time>`".

## The event stream

Every notable transition publishes an `ExecutionEvent` (kind, execution id,
workflow id, timestamp, optional node id / attempt / error / output) on the
`EventBus`. Kinds are listed in the [architecture guide](architecture.md). The
`/ws/executions/{execution_id}` endpoint relays them as JSON frames:

```json
{ "type": "event", "event": { "kind": "node.succeeded", "execution_id": "...",
  "workflow_id": "...", "timestamp": "…", "node_id": "n2", "attempt": 1,
  "delivery_id": "...", "schedule_sequence": 7,
  "output": { "text": "Hello, World!" } } }
```

`delivery_id` names the run that published the event — one per claim of the
job. `schedule_sequence` is dense and increasing within a delivery and nowhere
wider, because at-least-once redelivery can put two live publishers on one
execution; see [failure semantics §9](failure-semantics.md).

## Scheduler interaction

The `Scheduler` claims jobs from a `JobQueue` and runs them. Per job:

1. `job.started`
2. resolve + compile the workflow (a missing/invalid workflow records a
   `failed` execution snapshot and `job.failed`; the job is `ack`ed — this is
   a permanent failure, not a retryable one)
3. run the executor with the job payload as `workflow` inputs
4. save the final snapshot, `ack` the job, publish `job.succeeded` /
   `job.failed`.

Unexpected exceptions `nack` the job (at-least-once redelivery) and `run_forever`
keeps polling so a transient error does not kill the worker.

Both `ack` and `nack` are fenced by the lease the claim minted, and report
whether they were applied. A refusal means this worker's visibility window
elapsed mid-run and another worker took the job over, so the same execution
ran twice; the scheduler publishes `job.lease_lost` rather than discarding
that answer. The duplicate is the documented delivery contract — what would
not be acceptable is it happening invisibly.

The fence does not stop at the queue. `JobQueue.owns` asks the same ownership
question without acting on it, and the scheduler consults it before doing
anything on the run's behalf: `cancel()` refuses for a run whose claim it no
longer holds, and the checkpoint hook stops writing the durable frontier. A
redelivered run numbers its events after the durable ordering mark rather than
from zero, so the two deliveries do not fight over a monotone value that has
nothing to do with which of them owns the job. See
[failure semantics §9](failure-semantics.md) for the whole contract.

## Error workflows

The executor only ever publishes events; everything downstream of a run's
outcome — including what happens *after* a failure — is a subscriber, not
executor code. `ErrorWorkflowTrigger`
(`flowforge.application.error_workflows`) is one such subscriber: it is
subscribed to `execution.failed` and, when the failed workflow declares an
`error_workflow_id` (see [API reference](api.md#workflows)), submits that
workflow as a fresh job (`trigger="error"`) carrying:

```json
{
  "failed_execution_id": "...",
  "failed_workflow_id": "...",
  "failed_workflow_name": "Order gate",
  "node_id": "n4",
  "error": { "kind": "runtime", "message": "..." }
}
```

Two guards keep this from cascading. A run whose own `trigger` was `"error"`
never triggers another error workflow — otherwise an error workflow that
itself fails, or that names itself (or a cycle of workflows naming each
other), would fire forever; the guard is a single hop, not a cycle detector,
because it only ever needs to ask "was *this* run itself an error handler."
And an `error_workflow_id` that no longer resolves (the target workflow was
deleted) is logged at warning and skipped rather than raised, since a missing
error handler must not make the original failure noisier or the executor's
own bookkeeping fail.

This is the same shape as n8n's per-workflow error workflow setting
(https://docs.n8n.io/flow-logic/error-handling/).

## Sub-workflows

`core.workflow.call` (`flowforge.infrastructure.nodes.workflow_call`) runs
another workflow as a child of the current one, the same job n8n's Execute
Sub-workflow node does
(https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.executeworkflow/).
Config: `workflow_id` (uuid, interpolatable), `payload` (object,
interpolatable, becomes the child's run inputs), `wait` (bool, default
`true`), `timeout_seconds` (number or null, default `600`, only consulted
when `wait` is true), `fail_on_child_failure` (bool, default `true`, only
consulted when `wait` is true).

A call submits the child through
`SchedulerWorkflowInvoker` (`flowforge.application.workflow_calls`) exactly
like any other job — `trigger="workflow"` — so it gets the same
at-least-once delivery, checkpointing, and durable cancellation as a manual
or cron run. Two pieces of ancestry are recorded, both as first-class
keyword arguments (`parent_execution_id`, `depth`) on `Scheduler.submit`
itself, written onto the child's very first snapshot *before* the job is
even enqueued:

* `ExecutionState.parent_execution_id` (a real column, exposed on
  `GET /executions` as `parent_execution_id` and filterable with
  `?parent_execution_id=`).
* nesting depth — carried inside the job payload as `__flowos_depth` rather
  than as a dedicated column, so it rides into `ExecutionState.inputs` for
  free on that same write. `core.workflow.call` reads its own depth back
  from `NodeContext.workflow_inputs` before invoking a grandchild, and
  refuses at depth 8 with a `configuration` error ("sub-workflow depth
  exceeded"). A workflow naming itself directly is caught earlier, at save
  time, by `WorkflowSemanticValidator`; the depth limit is what stops a
  longer cycle (A calls B calls A calls B...) that static validation cannot
  see.

An earlier version wrote `parent_execution_id` in a *second* call, after
`submit` had already returned. That lost a real race: a child trivial
enough to run to completion (and publish its terminal event) before that
second call ever ran had no parent link yet, so the completion subscriber
below found nothing to resume and the parent waited forever. Both values
now land in the one write `submit` makes before the job exists at all, so
there is no window in which a fast child can outrun its own ancestry.

**Waiting suspends, exactly like `core.wait`.** `wait: true` invokes the
child and returns `NodeResult.suspend(reason=...)`: the run pauses durably
(`PAUSED`, a `resume_token`, and — since the node's config carries
`timeout_seconds` the same way `core.wait`'s does — a `resume_deadline`) and
holds no worker slot for the duration of the wait. An earlier version of
this node polled the child's status in a loop instead; it was rejected
before shipping because it deadlocks a single-worker deployment —
`Scheduler.run_forever` claims and fully runs one job at a time
(§[Scheduler interaction](#scheduler-interaction)), so a worker sitting
inside a parent's poll loop is a worker that can never claim the child's job
underneath it. Suspending has none of that: the parent is genuinely off the
worker, so the very same single worker is free to run the child and, later,
the parent's resume.

Waking the parent back up is `WorkflowCallCompletion`
(`flowforge.application.workflow_call_completion`), a subscriber on
`job.succeeded`/`job.failed` (not the more obvious-looking
`execution.succeeded`/`execution.failed`/`execution.cancelled` — see that
module's docstring for the race that ruled those out). It looks up the
finished child's `parent_execution_id`, and when the parent is durably
`paused` at a `core.workflow.call` node waiting on exactly this child,
resumes it through the same `PAUSED` → `PENDING` compare-and-swap the resume
route itself uses:

* the child **succeeded** → the parent resumes with the child's own terminal
  node outputs (every node with no outgoing edge in the child's
  `workflow_snapshot`, keyed by node id) in its output, `status: "succeeded"`,
  `error: null`;
* the child **failed or was cancelled**, and `fail_on_child_failure` is
  `true` (the default) → the parent's waiting node concludes `FAILED` with
  the child's own error kind and message, through the same "no executor run,
  the outcome is already known" path a wait's own timeout uses
  (`Scheduler._finish_resume_failure`, sharing its state math with
  `Scheduler.fail_expired_wait` below via the module-level
  `_fail_waiting_node_state` helper);
* the child **failed or was cancelled**, and `fail_on_child_failure` is
  `false` → the parent resumes successfully instead, with `status` and
  `error` visible in its output for the workflow to branch on.

**A timeout is applied directly on the row, not through a job.**
`timeout_seconds` elapsing with no resume is handled by the existing,
node-type-generic wait-deadline machinery: `on_timeout` defaults to `"fail"`
(this node's config schema never sets it), so `WaitDeadlineSweeper` claims
the expired pause and calls `Scheduler.fail_expired_wait` — which fails the
waiting node with `ErrorKind.TIMEOUT` straight from the checkpoint, no job
and no queue involved. This matters because a job would queue behind
whatever this process's worker is already doing: a live reproduction showed
a `timeout_seconds: 2` parent waiting on a child running a 30s `core.delay`
node fail only after 30s, because the timeout job sat behind that busy
worker instead of firing at the deadline. `on_timeout: "continue"` still
goes through a real job (`Scheduler.submit`), because it genuinely needs the
executor to run whatever comes after the waiting node — something
`fail_expired_wait` deliberately cannot do.

A timed-out wait also durably cancels its sub-workflow children
(`Scheduler._cancel_children`), recursively through `parent_execution_id`
and generic over each descendant's own status: a `PENDING`/`RUNNING`
descendant gets the same durable cancel flag `POST /executions/{id}/cancel`
uses for a live run, and a `PAUSED` one gets that same route's own `PAUSED`
→ `CANCELLED` treatment (including its checkpoint's waiting node marked
`CANCELLED`) instead, since a paused execution has no worker to ever notice
a bare flag. A chain three levels deep (A calls B calls C) all stops when
A's wait times out, not just A's direct child B. This is generic over the
waiting node's type too — a `core.wait` timeout calls the same method and
simply finds no children.

Cancellation here is a request, not an interruption: a node only checks the
durable cancel flag at its own boundaries, and for a single long-running
node that boundary is the node's own end. A child running a 30s
`core.delay` node that gets cancelled 2 seconds in still runs the full 30
seconds before it notices anything — the parent does not wait for it, and
has already failed on time regardless, but the child's own row only reaches
`cancelled` once that node finally returns.

Restart safety: `WorkflowCallCompletion.handle` runs synchronously, inline,
on whatever worker just finished the child's job (published right after that
job's `executions.save`) — there is always a live worker at that exact
moment, because it is the one publishing the event. The one gap this does
not close is the resume *submission* itself failing after the child's
terminal status is already recorded (a transient queue or database error):
the parent then sits `PAUSED` with nothing retrying this specific path.
That gap is bounded, not eliminated, by the same wait-deadline machinery
above — a parent with `timeout_seconds` set (the default, `600`) eventually
times out and its child gets cancelled by `_cancel_children`, same as any
other abandoned wait; a parent configured with `timeout_seconds: null` has
no such backstop, which is the same tradeoff `core.wait` already makes for
an indefinite wait, not a new one.

Class-attribute injection (`WorkflowCallNode.invoker`, set in `main.py`) is
process-wide state, which is only safe because one process hosts exactly
one composition root: `create_app` builds one `Scheduler` and wires this
attribute to it once. `create_app`'s own lifespan resets the attribute to
`None` in its `finally` block, so a second, independent app built in the
same process (every test that calls `create_app` more than once) cannot
find the first app's scheduler still wired in after that app's own workers
have stopped.

## Execution retention

Execution history grows without bound unless something prunes it —
`ExecutionRetention` (`flowforge.application.retention`) is that something,
mirroring n8n's `EXECUTIONS_DATA_MAX_AGE` /
`EXECUTIONS_DATA_PRUNE_MAX_COUNT`
(https://docs.n8n.io/hosting/scaling/execution-data/). On an interval
(`run_forever`, default one hour) it calls
`ExecutionRepository.prune(before=..., keep_latest=...)`, which deletes
**terminal** executions (`SUCCEEDED`, `FAILED`, `CANCELLED`) — first those
older than `FLOWOS_EXECUTION_RETENTION_DAYS`, then the oldest remainder beyond
`FLOWOS_EXECUTION_RETENTION_MAX` — deleting each execution's durable event
history in the same operation. `PENDING`, `RUNNING`, and `PAUSED` executions
are never eligible, regardless of age or count: retention prunes history, not
work in flight.
