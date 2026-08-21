# Observability

## 1. Identifiers

FlowOS uses five identifiers that are routinely conflated in workflow engines.
They are distinct here, and the distinction is load-bearing — retry safety and
external-system correlation both depend on it.

| Identifier | Identifies | Stable across | Unique per |
|---|---|---|---|
| `workflow_id` | the workflow **definition** | every run of it | workflow |
| `execution_id` | one **run** of a workflow | retries, resume | run |
| `node_id` | a node **within the definition** | every run | node in a workflow |
| `attempt` | one **try** of a node in an iteration | nothing | try |
| `iteration` | one **pass of a loop body** in a run | retries | node per iteration |
| `correlation_id` | one **logical node operation** | retries | node per iteration per run |
| `trace_id` | the **distributed trace** | — | trace |
| `request_id` | one **JSON-RPC message** | — | message |

Rules that follow, and that the code enforces:

- **A workflow id is not a trace id.** They travel in separate fields on
  `ExecuteRequest` and are never substituted for each other.
- **`execution_id` survives a resume.** Resuming a run continues the same
  execution, so external systems keyed on it stay consistent.
- **`attempt` is the only thing that changes on retry, and changes for no
  other reason.** It counts tries within one iteration and restarts at `1`
  on the next, so `attempt > 1` always means "this is a retry". Everything
  a node sends outward for deduplication must therefore *exclude* it.
- **`correlation_id` is `"<execution_id>:<node_id>"`** — derived, not stored,
  and widened to `"<execution_id>#<iteration>:<node_id>"` from the second
  loop iteration onward. It is what an external service should echo back.
- **`iteration` changes on a loop pass, not on a retry.** A second pass is a
  second intended side effect, so unlike `attempt` it *is* part of the key.
- **`request_id`** is the JSON-RPC envelope id. Transport-level only; never
  business-meaningful, never persisted.

### Idempotency

`NodeContext.idempotency_key` is `correlation_id`: one logical side effect per
node per loop iteration per run.

- Including `execution_id` makes a **retry** of the same node reuse the key, so
  a well-behaved service replays the original result instead of performing the
  side effect twice.
- Including `node_id` keeps **two different nodes** in one run distinct. Keying
  on the execution alone is a real bug: a workflow with two `notifly.send`
  nodes would have the second silently suppressed as a replay of the first.
- Including `iteration` keeps **two passes of a loop body** distinct. Omitting
  it is the same bug one level down: a `notifly.send` inside a loop that runs
  five times would send once and report five successes.

### Trace ids

`trace_id` is a W3C trace id: 32 lowercase hex characters, or `None` when no
tracer is configured. It is never fabricated — an untraced run propagates
`None` rather than a string of zeroes, so a downstream system is not handed a
meaningless trace.

Nodes forward it to external services as a `traceparent` header
(`00-<trace_id>-<span>-01`) or a protocol-native field (Pulse messages carry
`trace_id` alongside `correlation_id`).

---

## 2. Tracing

`setup_tracing` configures a global `TracerProvider` with an OTLP/HTTP exporter
when `FLOWOS_OTEL_ENDPOINT` is set, and otherwise leaves the no-op provider in
place — application code never needs to know whether a collector is attached.

Two span layers:

- `TracingMiddleware` wraps each HTTP request in a server span.
- `OtelNodeTracer` wraps **each node attempt** in a span named
  `node <node_type>`, carrying `flowos.node.type`, `flowos.node.id`,
  `flowos.node.name`, `flowos.workflow.id`, `flowos.execution.id`, and
  `flowos.attempt`.

Node spans matter because scheduler-driven runs have no enclosing HTTP request.
Without them a background execution would produce no trace at all — and the
node span is what gives the plugin a real `trace_id` to propagate.

The tracer reaches the executor through the `NodeTracer` port, so the
application layer never imports OpenTelemetry.

**Nothing sensitive is attached to a span**: no configuration values, no
inputs, no outputs, no credentials.

---

## 3. Metrics

Prometheus text format at `GET /metrics`. Each application instance owns an
isolated `CollectorRegistry`, so instances never leak counters into each other.

| Metric | Labels | Meaning |
|---|---|---|
| `flowos_http_requests_total` | method, path, status | HTTP requests |
| `flowos_http_request_duration_seconds` | method, path | HTTP latency |
| `flowos_executions_total` | status | terminal execution outcomes |
| `flowos_plugin_executions_total` | capability, node_type, outcome | plugin dispatches |
| `flowos_plugin_execution_duration_seconds` | capability, node_type | plugin latency |

`outcome` separates `failed` (the node returned a failure — usually the
caller's input) from `errored` (the dispatch itself raised — usually the
plugin's health). Keeping them apart is what lets an operator tell "this
integration is rejecting my input" from "this plugin is unhealthy".

UUID path segments are collapsed to `{id}` so HTTP metric cardinality stays
bounded. Plugin metrics are labelled by capability and node type only — an
execution id would be unbounded cardinality, and the failing execution is
recoverable from the trace and the plugin's error message instead.

---

## 4. Operator questions

| Question | Where |
|---|---|
| Which plugins are installed, and from which package? | `GET /plugins` |
| Which version, and what does it provide? | `GET /plugins/{capability_id}` |
| Is it ready? Is it actually dispatchable? | `status`, `bound`, `healthy` |
| When did it fail, and why? | `finished_at`, `error` |
| How many executions did it receive / fail? | `flowos_plugin_executions_total` |
| How long did calls take? | `flowos_plugin_execution_duration_seconds` |
| Which execution caused a failure? | node span (`flowos.execution.id`), and the warning log line naming capability, node type, and execution id |
| Can I correlate with the external service? | `correlation_id` echoed by the service; `traceparent` in the trace |

---

## 5. Logging

Structured logging via `structlog`; `FLOWOS_LOG_FORMAT=json` for aggregators,
`console` for development. `FLOWOS_LOG_LEVEL` sets the root level.

Plugin stderr is drained and re-logged by the host, so a plugin's diagnostics
reach the operator's log stream instead of blocking its process on a full pipe.
Plugin stdout is protocol-only: the runtime repoints file descriptor 1 at
stderr before serving, so a stray `print` in plugin code (or in a library it
imports) cannot corrupt the RPC stream.
