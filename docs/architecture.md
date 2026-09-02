# FlowOS Architecture

This document describes the architecture of FlowOS: the system context, the
layered structure, the execution pipeline, and the design constraints that
keep the codebase testable and extensible. It is the entry point for
architects and new contributors; the [developer guide](developer.md) covers
day-to-day workflows.

## Overview

FlowOS is a workflow automation platform. Users author workflows as visual
directed acyclic graphs (DAGs) in a React editor, persist them through a REST
API, and trigger runs manually, over a webhook, or from a queue. Each run is
executed by an asyncio engine that compiles the workflow once into a validated
plan and executes that plan against a registry of node plugins.

The product is intentionally rebuilt from scratch rather than forked: clean
architecture is enforced at the dependency level, the domain layer is pure
Python, and every node is a plugin discovered through Python entry points.

## System context

```
                        ┌───────────────────────┐
                        │      Management UI     │
                        │   (React + TypeScript) │
                        └──────────┬─────────────┘
                                   │ REST + WebSocket
                                   ▼
        ┌────────────────────────────────────────────────┐
        │                    FlowOS API                  │
        │   FastAPI · composition root · in-process worker│
        └───────┬──────────────┬───────────────┬──────────┘
                │              │               │
        ┌───────▼───┐  ┌───────▼──────┐  ┌─────▼────────────┐
        │ PostgreSQL │  │    Redis     │  │   Prometheus/OTel │
        │ (workflows,│  │  (ARQ job    │  │  metrics/traces   │
        │ executions,│  │    queue)    │  │                   │
        │ users, ...)│  └──────────────┘  └───────────────────┘
        └───────────┘
        │
        ▼
   External systems reachable from `core.http.request` nodes
   and external systems that POST to the webhook trigger.
```

External systems interact with FlowOS in three ways:

- **Webhooks** (`POST /webhooks/{workflow_id}`) start a webhook-enabled
  workflow with a shared-secret header.
- **REST clients** (including the UI) manage workflows, credentials, users,
  and executions.
- **WebSockets** (`/ws/executions/{execution_id}`) stream live execution
  events to the UI.

## Layers and dependency rules

The codebase follows hexagonal architecture. Dependencies point inward: the
domain layer imports nothing from the application, infrastructure, or
presentation layers, and the application layer knows only the ports (abstract
interfaces) that infrastructure implements.

```
                        Presentation
               REST · WebSockets · Webhooks
                           │
        ┌──────────────────▼───────────────────┐
        │              Application              │
        │  compiler · executor · scheduler ·     │
        │  events · auth · audit · credentials   │
        └───────────────┬───────────────────────┘
                        │  uses ports (interfaces)
        ┌───────────────▼───────────────────────┐
        │                Domain                  │
        │  workflow · execution · graph ·        │
        │  policies · expressions · identity     │
        └───────────────┬───────────────────────┘
                        │  ports implemented by
        ┌───────────────▼───────────────────────┐
        │            Infrastructure              │
        │  repositories · job queues · plugins · │
        │  secrets · rate limiting · security    │
        └────────────────────────────────────────┘
```

- **`flowforge.domain`** — pure Python (stdlib only). No FastAPI, no
  SQLAlchemy, no Pydantic, no Redis imports. Holds the workflow aggregate,
  execution state value objects, graph algorithms, policies, and RBAC models.
- **`flowforge.application`** — orchestration. Implements the compiler,
  executor, scheduler, event bus, expression engine, and services. Depends on
  ports defined in `application/ports.py`; never on concrete infrastructure.
- **`flowforge.infrastructure`** — concrete adapters. SQLAlchemy repositories,
  ARQ/memory job queues, entry-point plugin discovery, secret cipher, rate
  limiter, and the bundled core node plugins.
- **`flowforge.presentation`** — the FastAPI composition root and routers.
  `presentation/main.py` is the single place the application is assembled.

A naming note: the *product* is FlowOS but the Python packages keep the
historical `flowforge` names (`flowforge`, `flowforge-sdk`,
`flowforge-contracts`) so existing imports, plugin entry points, and
`uv run --package flowforge` invocations keep working.

## The workflow lifecycle

A workflow goes through three stages: **author**, **compile**, **execute**.

### 1. Author — the `Workflow` aggregate

A workflow is an immutable aggregate of `Node` and `Edge` value objects. It can
only be constructed through `Workflow.create`, which rejects any graph that
violates the documented invariants:

- duplicate node ids or edge ids
- empty workflow / empty node names / empty workflow name
- unknown source or target node references
- self-loops and duplicate edges
- cycles (detected with `domain/graph.find_cycles`)
- no entry point (every node reachable)
- detached nodes (not reachable from any entry point) are a warning

Nodes carry a JSON-like `config`, an optional per-node `retry_policy` /
`timeout_policy` override, and a registered `node_type` key. Edges carry an
optional `condition` expression and an optional `data_key` for routing a single
output field. Versioning is monotonic: updating a workflow preserves the id and
increments `version`.

### 2. Compile — `CompiledExecutionPlan`

`compile_workflow` converts a validated workflow into an immutable plan that
pre-computes everything the executor needs at run time:

- per-node incoming and outgoing `CompiledEdge`s,
- the effective `retry_policy` / `timeout_policy` (node override or workflow
  default — already resolved),
- the **parallel batches** of the graph (`domain/graph.parallel_batches`).

A batch is a set of nodes whose dependencies all live in earlier batches, so
every node in a batch may run concurrently and the number of batches equals the
critical path length. The executor never interprets raw workflow JSON.

### 3. Execute — `WorkflowExecutor`

The executor walks the plan's batches, runs every ready node concurrently via
`asyncio.gather`, and folds results into an immutable `ExecutionState` through
the domain transition tables. Details are in the
[engine guide](engine.md). A high-level view:

```
plan.batches ──► for each batch ──► for each node:
                                     ├─ taken? (all upstream succeeded AND
                                     │          all incoming edge conditions true)
                                     ├─ collect inputs (respecting data_key)
                                     ├─ run node (concurrent with batch peers)
                                     │    ├─ retries with backoff + jitter
                                     │    ├─ per-attempt + hard timeout
                                     │    └─ cancellation awareness
                                     └─ skip if a branch condition is false
          ──► fold node results into ExecutionState
          ──► terminal status: succeeded | failed | cancelled
```

Every state change is published on the internal `EventBus` as an immutable
`ExecutionEvent`. Persistence, metrics, and the WebSocket stream are decoupled
subscribers — the executor knows nothing about them.

## Event-driven decoupling

The executor publishes events; observers subscribe. The event kinds are the
single source of truth for what "happened":

| Group       | Kinds                                                        |
| ----------- | ------------------------------------------------------------ |
| execution   | `execution.started` `execution.paused` `execution.resumed` `execution.succeeded` `execution.failed` `execution.cancelled` |
| job         | `job.started` `job.succeeded` `job.failed`                   |
| node        | `node.started` `node.succeeded` `node.failed` `node.timed_out` `node.skipped` `node.cancelled` |

Subscribers are coroutines dispatched concurrently on each event. Current
subscribers include:

- the Prometheus `execution_finished` counter (`execution.succeeded`,
  `execution.failed`, `execution.cancelled`),
- the WebSocket stream endpoint, which relays matching events to connected
  clients.

Adding a subscriber (audit trail, notifications, a metrics exporter) does not
touch the executor.

## Scheduling and queueing

Runs are submitted through a `JobQueue` port:

- **Development** uses `MemoryJobQueue` — an in-memory at-least-once queue.
- **Production** uses `ArqJobQueue` on Redis.

The `Scheduler` is the pull side: it claims a job, resolves the workflow,
compiles it, runs it with a fresh executor, and `ack`s terminal outcomes.
Unexpected failures are `nack`ed so the job becomes claimable again
(at-least-once delivery). The worker loop runs inside `create_app`'s lifespan
whenever `start_worker` is true — the default, so a single API process still
works out of the box — but `FLOWOS_START_WORKER=false` on the API plus a
separately scaled `flowforge worker` process (same composition root, no HTTP)
is how a self-hoster scales dispatch independently of request traffic; see
`docs/deployment.md`.

`Job` carries a `trigger` classification — `manual`, `cron`, `webhook`,
`resume`, or `workflow` (the last for a sub-workflow submitted by
`core.workflow.call`). `ScheduleDispatcher` (`application/schedules.py`) polls
the schedule repository and submits a `trigger="cron"` job for every schedule
it claims whose next fire time has passed — see the [Schedules API](api.md#schedules).

## Auth, RBAC, and secrets

- Passwords are hashed with **Argon2id** (`Argon2PasswordHasher`); legacy
  PBKDF2 hashes keep verifying so accounts upgrade in place.
- Bearer tokens are **HS256 JWTs** (`JwtTokenService`) with allow-listed
  algorithms and required `exp`/`sub` claims.
- `POST /auth/bootstrap` seeds the first account (an `admin`) and only
  succeeds while the deployment has no accounts; `POST /auth/users` requires
  `user.manage`.
- Roles are `viewer`, `operator`, `admin`; permissions are granular strings
  (`workflow.read`, `workflow.execute`, `system.read`, …). Every REST endpoint
  and the WebSocket stream enforce a permission via `require_permission`.
- Credential payloads are **Fernet-encrypted at rest** in the SQL adapter and
  masked (`***`) on every API response.

See the [API reference](api.md) for the permission required per endpoint.

## Persistence

`WorkflowRepository`, `ExecutionRepository`, `UserRepository`,
`CredentialRepository`, and `AuditLogRepository` each have an in-memory and a
SQLAlchemy-backed implementation. `create_app` selects the set from
`Settings.use_production_infrastructure` (any `FLOWOS_ENV` other than
`development`). Rows are dumb storage — mapping to/from the immutable domain
objects happens in the repository adapters. Schema and migrations are
documented in [database.md](database.md).

## Observability

- **Logging** — structlog with console (development) or JSON lines
  (production) rendering; uvicorn loggers share the same pipeline.
- **Metrics** — `GET /metrics` renders Prometheus text format: request counters
  and duration histograms (UUID path segments collapsed to `{id}`) plus an
  execution-outcome counter.
- **Tracing** — an OTLP/HTTP exporter is configured when
  `FLOWOS_OTEL_ENDPOINT` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) is set; otherwise
  tracing is a no-op. Every HTTP request is wrapped in a server span.

## Frontend

The management UI is React 19 + TypeScript + Vite. It talks to the API through
a typed `fetch` client, keeps state in Zustand stores, renders workflows as
graphs with React Flow, edits node configuration in Monaco, and streams live
execution output over a WebSocket. The dev server proxies `/api` and `/ws` to
the backend.

## Key design decisions

- **Compile once, execute a plan.** Validation happens at authoring time;
  runtime never re-validates raw JSON.
- **Immutable state.** Every aggregate and state object is frozen and advanced
  with functional updates; mutation bugs are impossible by construction.
- **Ports and adapters.** Persistence, queueing, plugin discovery, secrets,
  rate limiting are all swappable interfaces.
- **Event bus over callbacks.** Cross-cutting concerns subscribe to events
  instead of being wired into the executor.
- **Plugin SDK with zero dependencies.** `flowforge-sdk` is the entire public
  surface for node authors and imports nothing from the core.
- **One execution authority.** `CapabilityRegistry` resolves every node type,
  whether it came from a built-in entry point or a lifecycle-managed plugin.
  `GET /nodes`, workflow validation, the scheduler, and credential resolution
  all read from it, so they cannot disagree about what a node is.
- **Plugin isolation is enforced, not assumed.** A plugin runtime is scoped to
  one installed distribution and one capability manifest, in-process and
  out-of-process alike; a plugin cannot execute node types it does not own.
  See `docs/plugins.md`.

## Known limitations and planned work

These are honest gaps relative to the roadmap and are tracked as future work:

- **Frontend tests** — vitest covers 88 cases of pure functions (no
  React-renderer/Playwright suite yet). CI runs lint, test, and build gates.
- **Pagination** — `/workflows` and `/executions` are paginated (`limit`,
  default 100, max 500; `offset`); `/credentials` still returns an unbounded
  list; `/nodes` is inherently small (registered node types); `/audit` is
  bounded (`limit`, default 100, max 500).
- **Production stack in CI** — the PostgreSQL/Redis path is covered by
  integration tests marked `integration` (Docker) but not exercised in the
  default CI run.
