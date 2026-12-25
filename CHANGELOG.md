# Changelog

All notable changes to FlowOS are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- The README was rebuilt around a composed hero of the editor and a finished
  run, produced by `docs/assets/capture.mjs` and `docs/assets/make_art.py`.

### Fixed

- The MiniGoogle, Pulse and NotiFly example integration suites run only when
  their `MINIGOOGLE_URL`, `PULSE_ADDR` or `NOTIFLY_URL` variable is set. They
  used to probe the localhost default port and run against whatever answered
  there, so an unrelated service on 8080 or 9090 turned four skips into four
  failures in the full suite.

### Security

- PyJWT 2.15.1, cryptography 50, urllib3 2.8.1, certifi, Mako, the OpenTelemetry
  packages, pytest 9, Vite 8.4.6 and Vitest 4.1.12 replace versions with published
  vulnerabilities.

## [0.5.0] - 2026-09-02

### Added

- `DESIGN.md` at the repository root: the visual identity every surface
  reads, with measured contrast for both themes.
- A landing page under `site/`, one static file with both themes, its claims
  traced in `site/trace.md`.
- `docs/assets/capture.mjs` and `docs/assets/gif.py`, which seed a demo
  deployment and produce the README hero, the landing page screenshot and the
  walkthrough GIF.

### Changed

- The editor's identity: amber (the running state) replaces mint as the
  accent, Archivo with its width axis replaces Manrope, the Vite template
  favicon and page title are replaced by the frontier mark and "FlowOS",
  selection is ink rather than the running colour, and node category tones
  no longer overlap the state colours. `frontend/DESIGN.md` moved to the root.
- The README: rewritten from a claim trace (`docs/readme-trace.md`), with a
  try-it command proven from a fresh clone, a guarantees table that names
  the test behind each promise, and the corrected repository URL.

## [0.4.0] - 2026-09-02

### Added

- **Declarative connectors.** A connector is a JSON file under
  `backend/src/flowforge/connectors/` describing a base URL, an auth scheme
  and HTTP operations with templated paths, queries, headers and bodies; the
  loader validates it at import and registers one node per operation. Shipped:
  Slack (`send_message`, `conversations_list`), Discord webhook, Telegram
  `send_message`, GitHub (`create_issue`, `create_issue_comment`,
  `get_repository`), GitLab `create_issue`, SendGrid `mail_send`, Stripe
  (`retrieve_customer`, `create_customer`). See `docs/connectors.md`.
- **Wait node modes.** `core.wait` declares `mode`: `webhook`, `form`,
  `interval` (resume after `timeout_seconds`) or `at` (resume at `resume_at`),
  the four modes n8n offers, on the one deadline mechanism; the inspector
  shows only the fields that apply and a paused run says when it resumes.
- **Browser end-to-end suite.** Five Playwright specs drive the real editor
  against the real API: sign in, settings and schedules, run and inspect,
  wait and resume, credentials. `npm run e2e`, and an `e2e` job in CI.
- **Fault injection in CI.** The integration job runs PostgreSQL and Redis as
  docker containers it can kill; the Jepsen nemesis gained a
  `docker:<container>` controller, so the crash suites run on every push
  instead of skipping.
- `GET /workflows` and `GET /executions` take `limit` and `offset`.

### Security

- The SSRF guard now resolves hostnames and pins every outbound connection
  (HTTP request node, connectors, OAuth2 exchanges, SMTP) to the validated
  address, closing the DNS-rebinding path to internal and metadata hosts.

### Removed

- The unused `SecretStore` port.

## [0.3.0] - 2026-09-02

The list 0.2.0 left open, closed the same way: a builder per track, a
separate reviewer, and a reproducer driving the live API before anything
counted.

### Added

- **Sub-workflows.** `core.workflow.call` starts another workflow with a
  payload; with `wait` the parent suspends like `core.wait` and is resumed by
  the child's terminal event with `{execution_id, status, outputs, error}` as
  the node's output, so no worker slot is held and a single-worker deployment
  cannot deadlock. `timeout_seconds` bounds the wait and cancels the child.
  Depth is limited to 8 and a workflow may not call itself. Executions record
  `parent_execution_id`; `GET /executions?parent_execution_id=` lists the
  children and the viewer links parent and child runs.
- **Durable cancellation.** `POST /executions/{id}/cancel` records
  `cancel_requested_at` on the row and answers `202` whether or not this
  replica owns the job. A claimed job sees the flag before it compiles, a
  running one at the next batch or loop boundary, so a cancel issued while
  another worker runs the job takes effect within one node attempt. A resume
  of a cancelled run is refused.
- **OAuth2 authorization code.** `credential_type` `oauth2_authorization_code`
  with a browser connect flow: `POST /credentials/{id}/oauth2/authorize`
  returns the provider URL with PKCE, `GET /oauth2/callback` exchanges the
  code, stores the tokens in the encrypted payload and redirects to the
  editor. Resolution refreshes near expiry with a compare-and-swap on the
  stored token, so two replicas refreshing at once cannot burn a rotated
  refresh token; the connect is audited. `FLOWOS_PUBLIC_URL` names the
  origin the provider returns to.
- **Wait node form mode.** `core.wait` accepts a `form` with typed fields;
  `GET /executions/{id}/resume?token=` renders a self-contained page a person
  without a login fills in, and the form post becomes the node's output with
  numbers and booleans coerced and required fields enforced.
- **Connectors.** `core.email.smtp` (STARTTLS, a `basic` credential, host
  allowlist `FLOWOS_SMTP_ALLOWED_HOSTS`, a lost answer ends `UNKNOWN` and is
  never retried), `core.set` (fields rendered against upstream data with the
  template syntax), and credentials on `core.http.request` (api key, bearer,
  basic, OAuth2) with a header-name allowlist.
- **Real stores in CI.** An `integration` job runs the migration chain and
  the Jepsen, ARQ and repository suites against PostgreSQL 17 and Redis 7
  service containers; the SQL repository suites run on both SQLite and
  PostgreSQL when a DSN is set, and fault injection skips cleanly where no
  server can be killed.
- Editor: cancel-requested state, Connect and Reconnect for OAuth2
  credentials, a fields editor for the wait form, a workflow picker for
  `core.workflow.call`, parent and child links on executions.

### Changed

- The four poll loops (worker, schedule dispatcher, wait sweeper, retention)
  share one `poll_forever` helper, so the worker now logs a failed pass
  instead of swallowing it.
- `Job.timeout_fail` replaces the free-form `Job.reason`.

## [0.2.0] - 2026-09-02

Production hardening measured against n8n, the reference this release was
built to beat for a self-hoster. Every feature below was reproduced by driving
the live API, and the whole suite runs green against the same tree.

### Added

- **Cron schedules, wired end to end.** A `Schedule` attached to a workflow
  fires on its own: `POST /workflows/{id}/schedules` with a five-field cron
  expression and an IANA timezone, `GET`, `PUT` and `DELETE` on
  `/schedules/{id}`. The dispatcher claims due schedules with a
  compare-and-swap on `next_run_at`, so N workers fire each schedule once, and
  a dispatcher that was down for an hour fires once on return, not twelve
  times. Fires carry `schedule_id` and `scheduled_for` in the run payload; a
  fire that fails to enqueue is recorded on the schedule as `last_error` and
  `last_failure_at` instead of vanishing into a log line.
- **`core.wait`: pause a run for an outside decision.** The node suspends the
  run durably (status `paused`, one node `waiting`) until
  `POST /executions/{id}/resume` supplies a payload, which becomes the waiting
  node's output. Resume is fenced on the executions row, so two concurrent
  resumes yield one `202` and one `409 not_paused`. A paused run can be
  cancelled without a worker. `timeout_seconds` with `on_timeout` set to
  `continue` or `fail` bounds the wait; a sweeper claims expired waits with the
  same compare-and-swap. Each pause mints a single-use resume token, shown to
  operators while paused, that a caller without a platform login can present
  as `X-FlowOS-Resume-Token`, rate limited like a webhook. Process-hosted
  plugins can suspend too: `suspended` is now a wire-protocol status and the
  reference plugin ships `flowos.demo.wait`.
- **Error workflows.** `error_workflow_id` on a workflow names the workflow to
  start when a run fails. The trigger is an event bus subscriber that submits
  the nominated workflow with `failed_execution_id`, `failed_workflow_id`,
  `failed_workflow_name`, `node_id` and `error` in its payload. A run started
  by an error never starts another, deleting a workflow another one names is
  refused with `409`, and a subscriber that raises can no longer abort the
  failing run's own finalisation.
- **Execution retention.** `FLOWOS_EXECUTION_RETENTION_DAYS` (default 30) and
  `FLOWOS_EXECUTION_RETENTION_MAX` (default 10000) prune terminal executions
  hourly, never a pending, running or paused one; `0` disables either bound.
- **Execution provenance.** Every execution now records how it started
  (`trigger`: `manual`, `webhook`, `cron`, `resume`, `timeout`, `error`) and
  the payload it started with; both are exposed on `ExecutionRead`.
- **OAuth2 client credentials.** `credential_type` `oauth2_client_credentials`
  with `token_url`, `client_id`, `client_secret`, optional `scope` and
  `audience`. Resolution exchanges for an access token over RFC 6749 Basic
  auth with form-encoded credentials, caches it until `expires_in` minus 30 s
  behind a per-credential lock, re-exchanges after, and hands nodes
  `access_token` and `token_type` but never the secret. The token URL passes
  the same SSRF guard as `core.http.request`.
- **Redis-backed rate limiting.** Login and webhook limits now live in Redis
  whenever the deployment has one, so the documented limits hold across API
  replicas; the in-memory limiter remains for development. Redis outages fail
  closed and warn once per minute.
- **A worker that runs on its own.** `flowforge worker` runs the job worker,
  the schedule dispatcher, the retention loop and the wait sweeper without
  HTTP; `FLOWOS_START_WORKER=false` turns them off in the API process.
  `docker-compose.yml` gains a `worker` service and healthchecks, so
  `docker compose up -d` is the whole install and `--scale worker=3` works.
- **A readiness probe that checks something.** `/health/ready` runs the
  database and Redis probes under a five-second timeout and answers `503`
  naming the failing check, without echoing driver errors to anonymous
  callers.
- **Editor.** A workflow settings drawer for the webhook secret, the maximum
  duration, the error workflow and schedules; cancel, retry-from-checkpoint
  and resume actions on executions with server-side filtering; the waiting
  state and the resume URL, token and deadline on a paused run; plugin health
  on the settings page; the OAuth2 credential form.

### Fixed

- Saving a workflow from the editor silently cleared `webhook_secret` and
  `max_duration_seconds`, because the form never sent them back.
- A new workflow's default template referenced a payload key that does not
  exist, so every fresh workflow failed on its first run.
- The Vite dev proxy swallowed deep links such as `/executions` and returned
  the API's `401` instead of the app.
- The worker command could not stop gracefully on Windows.

### Changed

- The `RateLimiter` port is now `async`.
- `docs/deployment.md` and `docs/architecture.md` describe what the code does:
  migrations run in the API image, the worker is a separate service, the
  cancel endpoint exists, the frontend has a test suite.

### Earlier unreleased work, folded into this release

- **Indeterminate execution outcomes.** `NodeStatus.UNKNOWN` and
  `ErrorKind.INDETERMINATE` distinguish "the node reported failure" from "the
  answer was lost". A lost answer is no longer retried blindly: the runtime
  consults the node's declared effect, and a node whose repetition is unsafe
  stops at `UNKNOWN` so a human reconciles rather than the platform sending a
  second notification or taking a second payment. `UNKNOWN` is terminal and is
  never re-run by a resume.
- **`NodeEffect` on every node** (`pure`, `read_only`, `idempotent`,
  `unsafe`). `unsafe` is the default and the fallback for an unrecognized
  value, so an author who has not considered retry safety cannot opt into
  duplicate side effects. Every shipped node is now classified honestly; a
  workflow author can override per node when they know the specific use
  (a `core.http.request` that is really a `GET`).
- **Supervised plugin lifecycle.** `PluginStatus.BACKOFF` and `RestartPolicy`:
  bounded exponential backoff with jitter, a restart budget counted in
  *consecutive* failures, crash-loop detection, and a stable-uptime window that
  clears the streak. A crash is now recoverable rather than permanent.
  Lifecycle transitions are serialized per plugin, so shutdown/restart/crash
  races cannot corrupt registry state.
- **`RuntimeRoutingPluginHost`.** `supported_runtime` is now honoured rather
  than advisory: each plugin is routed to the host its manifest asks for, and a
  capability requesting a runtime the deployment lacks fails to start instead
  of being silently downgraded.
- **The reference plugin ships as a real process plugin.** The production path
  — installed package → discovery → spawn → handshake → reconciliation →
  registry → executor → node → shutdown — is exercised by the product itself,
  with an end-to-end test that kills the real subprocess and watches the
  supervisor recover it. No fabricated distributions.
- **Plugin permissions** (`network`, `filesystem`, `credentials`,
  `environment`, `subprocess`), declared for operator review. `credentials` is
  genuinely enforced: a capability whose nodes require secrets without
  declaring the permission is refused at registration, both by the SDK while
  authoring and by the host at registration.
- **Resource governance.** `ResourceLimits` with per-limit enforcement
  reporting: limits the runtime applies are reported `enforced`, limits needing
  cgroups or a container are reported `delegated`, so FlowOS never claims a
  guarantee it cannot deliver. Per-capability concurrency limits and execution
  deadlines are applied at dispatch.
- **Backpressure.** `ConcurrencyLimits` bounds node attempts globally across a
  worker and optionally per execution, so a wide fan-out queues instead of
  opening a plugin request per node. Concurrent executions share one budget.
- **Plugin lifecycle metrics**: `flowos_plugin_start_total`,
  `flowos_plugin_crash_total`, `flowos_plugin_restart_total`, and the
  `flowos_plugin_ready` gauge, all actually emitted.
- **`flowforge plugin` CLI** — `init` scaffolds a package that is valid by
  construction, `validate` runs the same checks the host runs at registration,
  `inspect` shows what an operator sees. CI scaffolds a fresh plugin and runs
  its tests on every push.
- **Frontend test suite** (Vitest, 53 tests) covering the schema parser:
  primitives, nested objects, arrays, enums, defaults, required fields,
  validation failures, secrets, malformed schemas, and forward compatibility.
- `docs/failure-semantics.md` — the failure contract in full.


- **Capability-scoped plugin isolation.** A plugin runtime is now resolved from
  exactly one installed distribution and one capability manifest
  (`flowforge.infrastructure.plugins.isolation`). Only that distribution's
  entry points are loaded and only the node types its manifest declares are
  served, in-process and out-of-process alike. A manifest that declares a node
  its package does not implement fails at load time.
- **Explicit plugin identity.** Discovery returns a `PluginPackage`
  (distribution + manifest) and `ProcessPluginHost` launches
  `python -m …process_plugin --distribution … --capability …`, so the host
  knows exactly which plugin it starts and the subprocess knows exactly what it
  owns.
- **Handshake reconciliation.** `initialize` now verifies the manifest a plugin
  reports against the one discovery validated (id, version, runtime kind, node
  set) and tears the session down on any divergence.
- **Protocol version negotiation.** `is_protocol_compatible` enforces
  major-locked, minor-forward compatibility in both directions, honouring a
  capability's `min_protocol_version`. Unparseable versions fail closed.
- **Full execution context over RPC.** `ExecuteRequest` carries `workflow_id`,
  `node_id`, `node_name`, `attempt`, `workflow_inputs`, and `correlation_id`
  (feature flag `execution-context`), so an out-of-process node observes the
  same `NodeContext` an in-process one does.
- **`NodeContext.trace_id`, `.correlation_id`, `.idempotency_key`.**
  `correlation_id` is `"<execution_id>:<node_id>"` — stable across retries,
  distinct between nodes.
- **Per-node tracing.** `OtelNodeTracer` wraps every node attempt in a span, so
  scheduler-driven runs are traced and plugins receive a real W3C trace id to
  propagate.
- **`flowforge_sdk.capability_manifest`** builds a plugin's capability manifest
  from the node manifests it already declares, so the two cannot diverge.
- **`flowforge_sdk.resolve_endpoint`** — the shared outbound-endpoint policy for
  integration nodes.
- **`GET /plugins` and `GET /plugins/{capability_id}`** report each plugin's
  distribution, version, node types, credential requirements, lifecycle state,
  binding state, and failure reason; plus
  `flowos_plugin_executions_total` and
  `flowos_plugin_execution_duration_seconds` metrics.
- **Schema-driven node configuration in the editor.** The inspector renders a
  form from the node's `config_schema` and `required_credentials` — typed
  controls, enums, defaults, descriptions, required markers, a credential
  selector, and masked secret fields — with raw JSON retained as an advanced
  mode. No node types are hardcoded in the frontend.
- `docs/plugins.md` (canonical plugin architecture) and
  `docs/observability.md` (identifier convention, tracing, metrics).
- `examples/reference_plugin` joined the workspace, gained a capability
  manifest and a test suite, and is now the canonical plugin example.
- CI gates for frontend lint/build, plugin packaging, capability loading, and
  the process plugin runtime.
- Durable execution checkpoints for restart-safe recovery. The scheduler
  persists a versioned `ExecutionState` frontier after every batch that
  completes without failure (SQL-backed `checkpoint` column in production,
  in-memory store in development), and `POST /workflows/{workflow_id}/runs`
  accepts an optional `resume_from` execution id to continue a run from its
  latest checkpoint instead of starting fresh. The checkpoint restores the
  original run inputs, so a payload sent with `resume_from` is ignored. A
  resume is refused as a configuration error when the checkpoint's
  `workflow_version` does not match the stored workflow definition.

### Changed

- `GET /plugins` reports restart counts, crash timing, declared permissions,
  per-limit enforcement status, and each node's effect.
- `ExecuteRequest` gained `attempt` validation (`>= 1`).
- Plugin dispatch that loses its answer is counted as `indeterminate` rather
  than `errored`, keeping "the plugin is unhealthy" distinct from "we never
  found out".


- `CapabilityRegistry` is the single execution authority. Distributions that
  publish a capability are excluded from the simple `flowforge.nodes` binding
  path, so the two discovery mechanisms compose instead of racing to claim the
  same node types. A capability plugin's nodes become executable only after its
  plugin starts and binds.
- `bind_entry_point_nodes` now raises `NodeBindingError` instead of skipping a
  node type it cannot bind — an ambiguous registration fails the deployment.
- `CapabilityRegistry.bind` is atomic: runners are staged and committed
  together, so a malformed manifest can no longer half-register.
- Plugin discovery with no configured directories now scans every installed
  distribution rather than nothing, so an installed plugin works out of the box.
  Setting `FLOWOS_PLUGIN_DIRECTORIES` restricts discovery as before.
- A plugin that starts but cannot be bound is shut down again rather than left
  running unbound.
- Readiness requires a complete handshake (`ok`), not merely the absence of an
  error.
- MiniGoogle, NotiFly, and Pulse now publish capability manifests and are
  managed by the plugin lifecycle.
- Pulse `consume` returns `first_offset`, `last_offset`, and
  `committed_offset`, and its delivery guarantees (at-least-once, and the two
  crash windows around ack) are documented rather than implied.

### Fixed

- **A plugin crash mid-execution no longer causes a silent duplicate side
  effect.** Transport loss and RPC timeouts previously surfaced as ordinary
  runtime failures and were retried according to the retry policy.
- **A cleanly stopped plugin no longer reports itself as ready.** The
  `flowos_plugin_ready` gauge stayed at 1 after shutdown, and a plugin that
  failed to start produced no readiness series at all.


- **A plugin process is no longer a generic executor for every installed
  plugin.** The out-of-process runtime previously loaded all installed
  `flowforge.nodes` entry points and published a synthesized manifest, so a
  plugin process could execute unrelated plugins' nodes and its manifest could
  diverge from what it served. Both are now impossible.
- **NotiFly `send` no longer collides on its idempotency key.** The key
  defaulted to the execution id, so a workflow with two send nodes had the
  second silently suppressed by NotiFly as a replay of the first. It is now
  per node and still stable across retries.
- **A workflow id is no longer transmitted as a trace id.** `_HostRunner` sent
  `trace_id=workflow_id` and the subprocess reconstructed `workflow_id` from
  it; both now travel in their own fields.
- **`EntryPointNodeRegistry.requirements()` no longer reports no credentials.**
  It returned an empty tuple despite `NodeManifest` carrying
  `required_credentials`, which silently disabled credential injection when
  that registry was the authority and pushed nodes onto plaintext fallbacks.
- **Integration nodes can no longer be aimed at arbitrary internal addresses.**
  `base_url` is workflow-authored configuration and bypassed the SSRF guard
  applied to `core.http.request`; it is now constrained to the operator's
  endpoint, operator-declared hosts, or public addresses.
- Pulse gRPC streams are explicitly cancelled and channels are closed under a
  shield, so a cancelled or timed-out consume cannot leak a stream or socket.
- NotiFly `poll` reuses one HTTP client for its poll loop instead of opening a
  connection per poll (measured ~35x faster for a 30-poll run over a socket).
- `examples/reference_plugin` was absent from the workspace, ruff, mypy, and
  pytest configuration; it is now a first-class workspace member.

## [0.1.0] - 2026-08-08

### Added

- Phase 7 documentation set under `docs/`: an architecture guide with system
  context and layer diagrams, a database schema reference, an execution engine
  guide, the plugin SDK guide, a full API reference (endpoints, permissions,
  schemas, WebSocket frames), a deployment guide, and a developer guide with
  the quality gates and contribution conventions.
- `examples/` with sample workflows and a reference plugin.
  - Sample workflows: `hello.json` (constant → template starter),
    `order_gate.json` (conditional branch with `core.condition`, a parallel
    `greeting` branch, and a `core.fail` reject path), and `http_request.json`
    (outbound HTTP with config interpolation).
  - `examples/reference_plugin/`: a standalone, installable plugin package
    (`flowos-demo-nodes`) demonstrating `flowos.demo.sum` and
    `flowos.demo.uppercase` node types registered through the
    `flowforge.nodes` entry-point group.
- README and ROADMAP updated to reflect the completed Phase 4 and Phase 6
  work and the new documentation set.
- MiniGoogle search engine integration.
  - `services/minigoogle`: the MiniGoogle distributed search engine (Java 21)
    as a pinned git submodule, built by `docker compose` as a standalone
    service on port `8080`.
  - `examples/minigoogle_nodes/`: a uv workspace member plugin
    (`flowos-minigoogle-nodes`) exposing `mini.google.search`,
    `mini.google.suggest`, `mini.google.stats`, and `mini.google.crawl`
    workflow nodes. The base URL resolves from the node `base_url` config,
    `$MINIGOOGLE_URL`, or a localhost default.
  - `examples/workflows/minigoogle_search.json`: sample workflow that searches
    the index and branches on whether results were found.
  - `docs/minigoogle.md`: integration guide covering the Compose setup,
    node reference, failure behavior, and known limitations.
  - `docker-compose.yml` now also builds/runs MiniGoogle and wires
    `MINIGOOGLE_URL` into the API container.

### Fixed

- Bundled core node types so workflows can do real work out of the box. In
  addition to `core.noop`, the default deployment now registers
  `core.constant` (emit a fixed value), `core.delay` (sleep, then pass
  through), `core.http.request` (outbound HTTP with a lightweight SSRF guard
  that rejects loopback/private/link-local targets), `core.template` (render a
  string with `$name`/`$path.to.value` substitutions from merged inputs and
  the run payload), `core.condition` (evaluate an expression with the same
  engine as conditional edges and expose `result`/`value`), and `core.fail`
  (always fail with a configured message). Each is a plain SDK plugin with a
  manifest (display name, description, config schema, input/output keys),
  registered through the existing `flowforge.nodes` entry points.

- The node SDK's `NodeContext` now carries `workflow_inputs` (the run
  payload), so any node can react to run-specific data instead of relying
  solely on edge-delivered inputs.

- Frontend execution improvements.
  - The editor's Run action opens a run dialog with a Monaco JSON payload
    editor; the payload is sent with the run and exposed to nodes and
    expressions as `workflow`.
  - The execution viewer renders each streamed node output as a distinct
    labelled block.
  - New workflows are seeded with a runnable `constant → template` starter
    graph so the editor is immediately demonstrable.

- Frontend control plane (Phase 6).
  - Authentication flow with a Zustand token store persisted to
    `localStorage`, a login page, and a first-run bootstrap page that seeds
    the administrator account; every API call injects the bearer token and
    signs the user out on `401`.
  - Typed API client over `fetch` mirroring the backend schemas, plus
    Zustand stores for auth, workflows, executions, and credentials.
  - Workflow list page with create, run, edit, and delete actions gated by
    permission.
  - React Flow graph editor: node palette, drag-and-connect edges, layered
    auto-layout, per-node and per-edge inspection, and dirty tracking that
    persists edits through `PUT /workflows/{id}`.
  - Node configuration is edited with Monaco (JSON with live validation).
  - Live execution viewer that loads the initial state over REST and streams
    `snapshot`/`event` frames over the WebSocket, with an auto-scrolling
    event log.
  - Credentials manager with type-aware secret forms (API key, bearer, basic).
  - Settings page with RBAC-aware sections: account, node registry
    (`system.read`), audit log (`audit.read`), and user management
    (`user.manage`).
  - The Vite dev server proxies API and WebSocket traffic to the backend;
    the target is overridable with `VITE_PROXY_TARGET`.

- Workflow definition updates: `PUT /workflows/{id}` (`workflow.write`)
  replaces a definition, preserves the workflow id, and bumps the version so
  every stored definition is a monotonic revision. Mirrors create semantics
  (`422` on validation issues, `404` when the workflow does not exist).

- The WebSocket execution stream accepts the bearer token as a `token`
  query parameter in addition to the `Authorization` header, since browsers
  cannot attach request headers to a `WebSocket`.

- Observability: structured logging, Prometheus metrics, and OpenTelemetry.
  - Logging is built on structlog: console output in development, JSON lines
    when `FLOWOS_LOG_FORMAT=json` (or any non-development deployment). The
    uvicorn loggers are routed through the same processor pipeline so every
    process-wide event is structured.
  - `GET /metrics` exposes a Prometheus scrape target with request counters
    and duration histograms (UUID path segments collapsed to `{id}`) plus an
    execution-outcome counter fed by the event bus.
  - `setup_tracing` configures an OTLP/HTTP exporter when
    `OTEL_EXPORTER_OTLP_ENDPOINT` (or `FLOWOS_OTEL_ENDPOINT`) is set and
    otherwise runs as a no-op; every HTTP request is wrapped in a server span.
  - New settings: `FLOWOS_LOG_LEVEL`, `FLOWOS_LOG_FORMAT`,
    `FLOWOS_OTEL_ENDPOINT`, `FLOWOS_OTEL_SERVICE_NAME`.

- Admin-seeded user bootstrap.
  - `POST /auth/bootstrap` seeds the first account, which is granted the
    `admin` role. It only succeeds while the deployment has no accounts
    (`409` otherwise), so it cannot be replayed to escalate privileges.
  - `POST /auth/users` now requires the `user.manage` permission, so further
    accounts are created by an admin instead of anonymously.

- RBAC enforcement across the API.
  - Workflow endpoints are gated by permission: `WORKFLOW_READ` (list/get),
    `WORKFLOW_WRITE` (create), `WORKFLOW_DELETE` (delete), and `EXECUTION_READ`
    for the nested execution history.
  - Execution history endpoints require `EXECUTION_READ`; run triggers require
    `WORKFLOW_EXECUTE`; node registry endpoints require `SYSTEM_READ`.
  - The WebSocket execution stream now authenticates the bearer token and
    requires `EXECUTION_READ`; unauthenticated or unauthorized connections are
    rejected with a policy-violation close code.

- JWT/OAuth2 authentication hardening.
  - Passwords are hashed with Argon2id via `argon2-cffi`
    (`Argon2PasswordHasher`), replacing PBKDF2. Legacy `pbkdf2$` hashes keep
    verifying so existing accounts upgrade in place; the hasher accepts
    cost-tuning parameters for tests and memory-constrained deployments.
  - Bearer tokens are standard HS256 JWTs issued through PyJWT
    (`JwtTokenService`) with allow-listed algorithms and required
    `exp`/`sub` claims. Tokens signed by the previous stdlib service keep
    verifying because both produce standard HS256 JWTs with the same key.
  - `POST /auth/token` implements the OAuth2 password flow
    (`OAuth2PasswordRequestForm`), and `get_current_user` now reads the
    `Authorization` header through `OAuth2PasswordBearer`, so the interactive
    API docs can sign in. Failed and successful logins stay rate-limited and
    audited as before.
  - The default development token secret was strengthened to meet PyJWT's
    32-byte key-length guidance for HS256.

- Fernet-encrypted secret storage: credential payloads are encrypted at rest
  in the SQL adapter with a `FernetSecretCipher` keyed by
  `FLOWOS_SECRET_ENCRYPTION_KEY`, so plaintext never reaches the database.
  The key is required in non-development environments, reads fail closed when
  the key does not match or the ciphertext was tampered with, and responses
  stay masked at the API boundary.

- Repository scaffolding and documentation.
  - MIT license, README, contributing guide, code of conduct, security policy,
    changelog, and roadmap.
  - CI skeleton with GitHub Actions.
- Tooling and quality gates.
  - uv workspace for `backend` and `flowforge-sdk` with a single lockfile.
  - Ruff formatting/linting, mypy strict, pytest with 95%+ coverage.
  - Frontend scaffold: Vite, React, TypeScript, Tailwind.
  - Makefile, docker-compose stack (PostgreSQL, Redis, API), and Dockerfiles.
  - Liveness and readiness endpoints with tests.
- Domain layer (stdlib-only, no framework imports).
  - `Workflow` aggregate with `Node`/`Edge` value objects and immutable,
    read-only snapshots.
  - Structural and graph validation: duplicate ids, unknown references,
    self-loops, duplicate edges, cycles, entry points, detached nodes.
  - `RetryPolicy` (fixed/linear/exponential backoff with jitter) and
    `TimeoutPolicy` value objects.
  - Execution state value objects with validated status transitions
    (`NodeStatus`, `ExecutionStatus`, attempts, checkpoints as snapshots).
  - RBAC models: `User`, `Role`, `Permission`, and role-to-permission mapping.
- Compiler and execution engine.
  - Expression and template engine: literals, dotted references, arithmetic,
    comparisons, boolean logic, and `{{ ... }}` interpolation
    (`evaluate`, `satisfies`, `interpolate`).
  - Workflow compiler producing an immutable `CompiledExecutionPlan` with
    topological ordering and parallel batch planning.
  - Async DAG executor: conditional edges, data-key routing, retries with
    backoff, per-attempt and hard timeouts, cancellation, and
    checkpoint-snapshot resume.
  - In-process `EventBus` with core execution and node lifecycle events.
  - Ports (`NodeRunner`, `NodeRegistry`, `JobQueue`, `WorkflowProvider`) plus
    the `MemoryJobQueue` in-memory at-least-once implementation and the
    `core.noop` node plugin.
  - Entry-point node registry that lazily discovers node plugins through
    `importlib.metadata` (`flowforge.nodes` group).
  - Scheduler dispatching jobs through the `JobQueue` port: submits
    manual/cron/webhook-classified jobs, claims and runs them with the
    executor, acknowledges terminal outcomes, requeues unexpected failures,
    and publishes `job.*` lifecycle events.
  - Repository adapter ports (`WorkflowRepository`, `ExecutionRepository`)
    with in-memory implementations; the scheduler records the final execution
    snapshot of every run when given an execution repository.
- `flowforge-sdk` with `BaseNode`, `NodeContext`, `NodeResult`, `NodeManifest`,
  and `NodeOutcome`, validated by a 15-test SDK suite.
- REST API foundation.
  - FastAPI application assembled in a composition root
    (`flowforge.presentation.main`) with in-memory repositories and the
    scheduler injectable for tests or alternate deployments.
  - Workflow CRUD endpoints (list, create, get, delete) with structural
    validation mapped to 422 responses.
  - Execution history endpoints (filter by workflow) and a manual run trigger
    that queues jobs through the scheduler and returns a 202 acknowledgment.
  - Pydantic request/response models and an 18-test presentation suite
    exercising the HTTP layer end-to-end.
  - Node registry endpoints (`GET /nodes`, `GET /nodes/{node_type}`) exposing
    plugin manifests; the `NodeRegistry` port and `EntryPointNodeRegistry`
    gained a `list()` operation and the registry is injectable through
    `create_app`.
  - Authentication endpoints (`POST /auth/login`, `POST /auth/users`,
    `GET /auth/users`, `GET /auth/me`) with HMAC-signed bearer tokens and
    PBKDF2 password hashing built entirely on the standard library.
  - `AuthService` composing the new `UserRepository`, `PasswordHasher`, and
    `TokenService` ports, plus the `get_current_user` dependency and a
    `require_permission` guard wired into role-based access checks.
  - Audit log: immutable `AuditEvent` domain value objects with
    `MappingProxyType` detail, an `AuditLogRepository` port with an
    append-only in-memory adapter, an `AuditService` facade, and a
    `GET /audit` endpoint (filters for action/actor/resource, RBAC-gated on
    `audit.read`). Successful and failed logins plus permission denials are
    recorded automatically.
  - Credential CRUD endpoints (`GET/POST /credentials`,
    `GET/DELETE /credentials/{id}`) with immutable `Credential` value objects,
    a `CredentialRepository` port and in-memory adapter, and masked payloads
    (`***`) on every response so secret material never crosses the API
    boundary; creation and deletion are audited.
  - Public webhook trigger (`POST /webhooks/{workflow_id}`): workflows can be
    created with an optional `webhook_secret`, enabling external callers to
    start runs by presenting the matching header (constant-time comparison).
    Unknown ids and non-webhook workflows both answer 404, secrets are never
    serialized (responses expose `webhook_enabled` only), and accepted or
    rejected webhook attempts are audited.
  - WebSocket execution streaming (`GET /ws/executions/{execution_id}`):
    connects and immediately receives a `snapshot` frame with the current
    execution state, then a stream of `event` frames as the engine publishes
    node and lifecycle events. The connection closes cleanly once the
    execution reaches a terminal state, subscriptions are torn down on
    disconnect, and unknown or malformed ids answer an error frame and a
    1008 close.
  - Rate limiting: a thread-safe sliding-window `RateLimiter` port with an
    in-memory `SlidingWindowRateLimiter` (bounded per-key history, expired
    hits pruned on every check). A `rate_limited` dependency keys budgets by
    client IP and answers over-budget requests with `429` plus a
    `Retry-After` header; denials are audited. Applied to login
    (`POST /auth/login`) and the public webhook trigger
    (`POST /webhooks/{workflow_id}`).
- End-to-end run lifecycle.
  - Manual run and webhook triggers now assign and return an `execution_id`
    and record a `pending` snapshot at submission, so every run is observable
    (via the execution history and the WebSocket stream) from the moment it
    is queued. Configuration failures (unknown workflow, invalid workflow)
    record a `failed` execution snapshot.
  - The job worker now runs from the API lifespan: `create_app` gained a
    `start_worker` option (enabled for the module-level `app`) that drives the
    scheduler in the background, so submitted runs are executed without a
    separate process and the finished execution is inspectable through the
    history endpoints.
  - WebSocket execution streams close immediately with code `1000` when the
    execution is already in a terminal state, instead of polling forever for
    events that can no longer arrive.
- **(Planned)** Persistence, OAuth2/Argon2 authentication hardening,
  observability, the remaining REST endpoints, WebSockets, and the React
  frontend.

### Fixed

- The workflow editor no longer flickers between the loading spinner and the
  canvas when creating or editing a workflow. The load effect previously
  depended on the `useReactFlow` instance, whose identity changes once the
  canvas viewport initializes, re-triggering the effect in an endless loop.
  The effect now keys only on the workflow id, reads the React Flow instance
  through a stable ref, and its handlers are memoized.
- Running a workflow from the workflow list now opens the same payload dialog
  as the editor's Run action (instead of triggering a run with an empty
  payload), so list runs can pass run-specific data to nodes and expressions.
- The `RpcClient` constructor test no longer fails under Python 3.14 (the CI
  runtime), where `asyncio.get_event_loop()` raises instead of creating a loop
  implicitly. The test is async so it runs inside pytest-asyncio's event loop.

### Changed

- **Brand transition: FlowForge is now FlowOS.** All user-facing branding
  (docs, README, docker-compose project/credentials, environment variables,
  the webhook secret header, and the job worker task name) uses the FlowOS
  name. The rename is cosmetic: no platform behavior or API contract changed.
- Backwards compatibility is preserved for stable identifiers:
  - Python package and distribution names stay as `flowforge`,
    `flowforge-sdk`, and `flowforge-contracts` so existing imports,
    `uv run --package flowforge` invocations, and plugin entry points keep
    working; the `flowforge.nodes` and `flowforge.capabilities` entry-point
    groups are unchanged.
  - Environment variables accept the new `FLOWOS_*` names with the legacy
    `FLOWFORGE_*` names still honored as a fallback.
  - The webhook secret header is now `X-FlowOS-Webhook-Secret`, with the
    legacy `X-FlowForge-Webhook-Secret` header still accepted.
- CI now enforces the full quality gate (Ruff lint and format, mypy strict,
  pytest with 95% coverage) on every push and pull request.
- Repository hygiene: dropped the unused `pydantic-settings` dependency,
  removed the orphaned `get_event_bus` provider, aligned `.env.example` with
  the token secret actually read at startup, and brought the README's layout,
  status table, and documentation links in line with the roadmap.
- Release accuracy: README and ROADMAP claims were aligned with what the
  codebase actually delivers (in-memory checkpoint snapshots instead of
  durable persistence, and manual/webhook triggers with cron still planned).
  `docker-compose.yml` now overrides `FLOWOS_SECRET_ENCRYPTION_KEY` from the
  environment with a documented development default.
- MiniGoogle contract coverage: the `mini.google.search`,
  `mini.google.suggest`, `mini.google.stats`, and `mini.google.crawl` node
  contracts were verified against the running MiniGoogle service. Contract
  tests now assert the exact request shape (content-type, `page`/`pageSize`,
  `q`-only suggest queries, URL encoding) and a new env-gated integration
  suite exercises the real HTTP endpoints when a MiniGoogle instance is
  reachable.
