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
(and a matching `resume_url`) only while `status` is `paused` and only to a
caller holding `workflow.execute`. `POST /executions/{execution_id}/resume`
accepts it via the `X-FlowOS-Resume-Token` header when no `Authorization`
header is present at all, compared in constant time — see
[the API reference](api.md#resuming-a-paused-run) for the wire contract and
[failure semantics](failure-semantics.md#pause-and-resume) for what makes it
single-use. Both the deadline and the token are cleared the instant the
execution leaves `PAUSED`, by whichever path gets there first (resume,
timeout, or cancel).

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
