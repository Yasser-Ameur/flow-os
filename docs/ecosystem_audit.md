# FlowOS Ecosystem Audit

> **HISTORICAL DOCUMENT — partially superseded.**
>
> This ecosystem analysis is dated **2026-08-10**. Its integration research on
> NotiFly, Pulse, MiniGoogle, and NEXUS remains useful, but its FlowOS
> findings are stale:
>
> * **F1 (credential injection is not wired) is resolved.** `ExecuteRequest`
>   and `NodeContext` both carry `credentials`, the executor resolves a node's
>   declared requirements before every attempt, and a missing required
>   credential fails the node closed.
> * The claim that `ExecuteRequest`/`NodeContext` have no credentials field is
>   obsolete, as is the claim that `resolve_credentials` is never called.
> * The idempotency guidance ("wire idempotency key from `execution_id`") was
>   implemented and then **corrected**: keying on the execution alone makes two
>   send nodes in one workflow collide. The key is
>   `"<execution_id>:<node_id>"`; see `docs/observability.md`.
>
> Read **`docs/plugins.md`** and **`docs/observability.md`** for current
> behaviour.

---

**Date:** 2026-08-10
**Scope:** FlowOS, NotiFly, Pulse, MiniGoogle, NEXUS — the four-sibling + embedded integration target.
**Status:** Analysis complete. Build work is next (see Phase 8.6 of ROADMAP.md).

---

## 1. Executive summary

FlowOS is a workflow orchestration runtime (Python/FastAPI + ARQ/Redis + SQLite,
plugin SDK over stdio). It already ships one ecosystem integration — MiniGoogle
(Java search engine, embedded as a submodule, REST + FlowOS plugin) — which is the
proven pattern to replicate for the remaining siblings.

Verified facts that shape the build:

1. **Credential injection is NOT wired end-to-end.** Node manifests and the
   contract declare `required_credentials`, and a `resolve_credentials` helper
   exists, but the execution path never binds a credential to a node:
   `ExecuteRequest` and `NodeContext` carry **no** credentials field, and
   `resolve_credentials` is referenced only by `application/credentials.py` and its
   `__init__` (never called from executor/scheduler/API). This is the #1 blocker
   for NotiFly (API-key auth) and NEXUS (provider API keys).
2. **NotiFly is async and idempotent.** POST returns 202 + outbox → dispatcher
   worker. A FlowOS node must poll `GET /v1/notifications/{id}` — it cannot get a
   synchronous result. This maps cleanly onto FlowOS checkpoints/resume.
3. **Pulse is gRPC, not REST.** A Pulse integration needs a gRPC-capable node plus
   broker lifecycle, not an HTTP node.
4. **SSRF posture exists.** `core.http.request` blocks loopback/private/link-local/
   multicast and non-http(s) schemes; the MiniGoogle nodes add their own scheme
   allowlist. New HTTP-based nodes must follow the same posture.
5. **Test baseline is green.** FlowOS: ruff + ruff-format + mypy strict + 1069
   pytest (incl. live MiniGoogle integration tests, ci.yml). NotiFly/Pulse/MiniGoogle
   each have their own passing suites.
6. **`docs/` CI** is the untrusted seam; API `docs/` surfaces are untested against
   real traffic. Keep that in mind when treating docs as source of truth.

---

## 2. Repositories and verification

| System | Repo | Language | Status | Verified against |
|---|---|---|---|---|
| FlowOS | `C:\Users\exe\Desktop\Projects\FlowOS` | Python 3.13 | `main` ahead of `origin/main` by 7 commits, tree clean | `backend/`, `contracts/`, `frontend/`, `examples/`, CI |
| NotiFly | `C:\Users\exe\Desktop\Projects\NotiFly` | Python | sibling, not in FlowOS workspace | API routers, schemas, enums, service docstring, commit log |
| Pulse | `C:\Users\exe\Desktop\Projects\Pulse` | Go | sibling | `.proto` files (broker/admin/pubsub/model) |
| MiniGoogle | `C:\Users\exe\Desktop\Projects\FlowOS\services\minigoogle` (submodule `83cb006`) | Java | embedded | plugin `nodes.py` + integration tests |
| NEXUS | `C:\Users\exe\Desktop\Projects\NEXUS` | Python | sibling | README + deep audit |

---

## 3. Per-system verified facts

### 3.1 FlowOS (the host)

- **API** (root-mounted, no `/api` prefix; JSON):
  - `POST /token`, `POST /refresh` (auth)
  - `GET|POST /workflows`, `GET|PUT|DELETE /workflows/{id}`, `GET /workflows/{id}/versions`
  - `GET /nodes` (plugin + core node manifests, schema-driven frontend rendering)
  - `GET|POST /credentials`, plus update/delete
  - `POST /workflows/{id}/runs` — `RunRequest{payload, resume_from}` → `RunRead{execution_id, run_id, job_id}`; `resume_from` drives checkpoint-based resume
  - `POST /webhooks/{workflow_id}` — 202, `X-FlowOS-Webhook-Secret` (legacy `X-FlowForge-Webhook-Secret`), constant-time compare, rate-limited (10/60s), unknown/no-secret → 404 (no leak), bad secret → 401 + audit DENIED
  - `GET /audit` (audit trail)
  - `WS /executions/stream` (live run events)
  - `GET /health/live`, `/health/ready`, `/health/metrics`
- **Execution:** compile → parallel DAG batches → retries, per-attempt + hard timeouts, conditional edges, cancellation, checkpoint-based resume (`ExecutionCheckpoint`, `CHECKPOINT_SCHEMA_VERSION=1`; node results durable via `CheckpointWriter`). Status transitions validated by domain tables.
- **Event kinds** (`application/events.py`): `execution.started|succeeded|failed|cancelled|resumed`; `node.started|succeeded|failed|timed_out|skipped|cancelled`; `job.started|succeeded|failed`. `ExecutionEvent{kind, execution_id, node_id, message, payload}`.
- **Metrics** (Prometheus): `flowforge_executions_total`, `flowforge_nodes_total`, `flowforge_node_duration_seconds`, `flowforge_execution_duration_seconds` (status/node_type labels).
- **Contracts** (`contracts/src/flowforge_contracts`):
  - `NodeContract{schema_version, node_type, display_name, description, category, input_keys, output_keys, input_schema, output_schema, defaults, examples, required_credentials, extra, capability}`
  - `CapabilityManifest{plugin_id, name, version, description, capability, runtime, supported_runtime, min_protocol_version, nodes, credentials, extra}`
  - `ExecuteRequest{node_type, inputs, config, trace_id, execution_id, request_id}` — **no credentials**
  - `ExecuteResult{execution_id, status, output, error, sync, request_id}`; `ExecutionStatus{succeeded, failed}`
- **SDK** (`examples/reference_plugin`, `flowforge_sdk`):
  - `NodeContext{workflow_id, execution_id, node_id, node_name, attempt, config, inputs}` — **no credentials**
  - `NodeResult{succeeded, output, error, output_keys, outputs}`
  - `NodeManifest{node_type, display_name, description, category, icon, version, input_keys, output_keys, input_schema, output_schema, defaults, examples, required_credentials, extra, capability}`
  - Plugin runs in a subprocess over stdio (`RuntimeKind.PROCESS`); `_HostRunner` translates host ↔ SDK types.
- **Core node types:** `core.http.request` (SSRF-guarded), `constant`, `condition`, `noop`, `delay`, `fail`.
- **Policies** (`domain/policies.py`): `RetryPolicy{max_attempts=3, initial_backoff_seconds=1.0, multiplier=2.0, max_backoff_seconds=60.0, jitter=0.1}`, `TimeoutPolicy{per_attempt_seconds, hard_seconds}`.
- **Credentials:** `FernetSecretStore` (Fernet-at-rest) vs `PlaintextSecretStore` (dev-only). `CredentialProvider` port: `list/get/create/update/delete`. API keys/bearer/basic credential types. **Resolution is not wired into execution (see Finding F1).**
- **Scheduler:** `submit` → job queue (`MemoryJobQueue` / ARQ-Redis) → worker `run_job` with `_run_job_with_retries` and `restore` (checkpoint resume). At-least-once semantics.
- **Frontend:** React 19, React Flow (`@xyflow/react`), Monaco editor, Tailwind v4, React Router 7, Zustand, Vite 8, oxlint. Schema-driven node palette from `NodeManifestRead`.
- **Interpolation:** config strings interpolate `{{ payload.x }}` (run payload; docstrings also show `{{ workflow.key }}`) before a node runs.

### 3.2 NotiFly (notification orchestration)

- **API** (`/v1`):
  - Apps: `POST /v1/apps` (returns one-time `api_key`), list apps, create/list/delete API keys per app
  - Templates: `POST /v1/templates` (validates variables at creation), list/get/update/delete, `POST /v1/templates/preview`
  - Notifications: `POST /v1/notifications` (**202**; honors `Idempotency-Key` header end-to-end — same key + app → same notification, replay returns same response), `GET /v1/notifications/{id}`, `GET /v1/notifications/{id}/deliveries`, `POST /v1/notifications/{id}/cancel`
  - Operations: notification/delivery/application lists, `GET /v1/operations/deadletters`, `POST /v1/operations/notifications/{id}/retry`, `GET /v1/operations/audit`
  - Health: `GET /health/live`, `/ready`, `/metrics`
- **Request shape:** `{notification: {event, template_id, variables}, channels: [{channel_type, recipient, provider_config_overrides}], scheduled_at?, trace_id?}` — `channel_type` ∈ {email, webhook, sms}, min 1 channel.
- **Lifecycle enums:** `NotificationStatus{pending, pending_scheduled, delivering, completed, partial, failed, cancelled}`; `DeliveryStatus{pending, delivering, delivered, failed, cancelled}`; `AttemptStatus{pending, delivering, succeeded, failed}`.
- **Semantics:** async send via outbox → dispatcher worker (ARQ tasks + cron); provider calls happen in the worker, not the API; retries clamped `max_attempts = max(1, min(config.get("max_attempts", 3), 5))` with `retry_backoff_seconds` from channel config; `scheduled_at` defers first delivery; partial failure recorded as `partial`.
- **Auth:** app-scoped `X-API-Key`. Channels: email (SMTP adapter), webhook (HTTP POST), sms (provider adapter).

### 3.3 Pulse (event streaming, Go)

- **gRPC** (`pulse.v1`):
  - `BrokerService`: `GetBrokerInfo`, `CreateTopic`
  - `AdminService`: `Admin`, `ListTopics`, `DeleteTopic`
  - `PubSubService`: `Publish` (unary), `Subscribe` (server-stream), `Ack` (unary)
- **Model:** `Message{key, value, headers}`; `Record{offset, timestamp_ms, message}`; `TopicConfig{retention_ms, max_segment_bytes, delete_retention}`; `Topic{name, partitions, config}`; `AckRequest{consumer, topic, partition, begin_offset, end_offset}` → `AckResponse{acked, error}`.
- **Semantics:** publish ack after durable append (at-least-once); per-partition ordering; consumer ack of contiguous offset ranges; subscribe resumes from last acked offset. Single partition in the current phase.
- **Runtime:** `cmd/pulse` CLI (publish/consume/topics); HTTP health + Prometheus metrics alongside gRPC; append-only segment log (checksummed batches, sparse offset index); no clustering/Raft yet.

### 3.4 MiniGoogle (search, Java) — the proven integration

- Submodule pinned to `83cb006` at `services/minigoogle`; Spring Boot; REST:
  - `POST /api/v1/search` `{query, page, pageSize}` → `{executionTimeMs, totalResults, results: [{url, title, snippet, score, bm25Score, pageRankScore}], didYouMean}`
  - `GET /api/v1/suggest?q=` → `[string]`
  - `GET /api/v1/stats` → `{documentCount, vocabularySize, averageDocumentLength, version}`
  - `POST /api/v1/crawl` `{url}` → `{success, title, url}` or `{success: false, error}`
- **FlowOS plugin** (`examples/minigoogle_nodes`): node types `mini.google.search`, `mini.google.suggest`, `mini.google.stats`, `mini.google.crawl`; config keys `query/page/pageSize/url/base_url` (interpolatable); outputs `{results, totalResults, executionTimeMs}`, `{suggestions}`, `{stats}`, `{crawl}`; failures returned as `NodeResult.failure` with message. Sample workflow `examples/workflows/minigoogle_search.json` uses `{{ payload.query }}` interpolation.
- **CI:** `ci.yml` runs live MiniGoogle integration tests (`test_minigoogle_integration.py`) against a booted cluster.

### 3.5 NEXUS (knowledge discovery)

- Sibling repo; Python; two packages:
  - `nexus_knowledge` — deterministic knowledge engine: ingest → extract → graph → hybrid retrieval → GraphRAG → uncertainty/contradiction/gap analysis → **verified knowledge updates**.
  - `nexus_runtime` — provider-neutral, fault-tolerant research runtime: agentic planning, decomposed execution, evidence-based conclusions, structured verdicts; proposes knowledge updates through the engine's service boundary (never touches the engine DB directly).
- Integration surface for FlowOS is the **service boundary / APIs**, not internal DBs (same isolation principle MiniGoogle uses: REST + SDK).

---

## 4. Findings

### F1 — Credential injection is not wired (BLOCKER)
`required_credentials` is declared in SDK manifests and `NodeContract`, and
`resolve_credentials(provider, requirements)` exists in
`backend/src/flowforge/application/credentials.py`, but:
- `ExecuteRequest` (contract) and `NodeContext` (SDK) have **no credentials field**;
- `resolve_credentials` is never called by the executor, scheduler, or any API;
- node `config` is plain `dict` with no mechanism to reference a named credential.

Every sibling integration that needs auth (NotiFly `X-API-Key`, NEXUS provider
keys) is blocked on this. **This is the first build item.**

### F2 — No per-node named-credential binding
`CredentialRequirement` is `{credential_type, description, scopes}` — it describes
*what kind* of credential a node needs, but node config has no way to say *which*
stored credential to use. Need a config convention (e.g. `config["credential"] =
"<CredentialId>"`) plus runtime resolution + injection, redacted from checkpoints/audit.

### F3 — NotiFly is async by design
202 + outbox means FlowOS cannot get a synchronous send result. Two clean options:
(a) node returns after scheduling, workflow proceeds on `pending` and a poll/verify
node gates the outcome; (b) a dedicated node that waits/polls `GET /v1/notifications/{id}`
— checkpoints make this safe across worker restarts. Deliveries must also be
monitored (partial = some channels delivered).

### F4 — Pulse is gRPC; no FlowOS node exists
No `pulse.*` nodes yet. Requires a node that speaks gRPC (`grpcio`), plus broker
lifecycle (create topic, broker info) and per-consumer offset state. `Subscribe` is
server-streaming — long-lived — so a FlowOS node should expose bounded consume
(poll `n` records, ack range), matching the checkpoint model.

### F5 — SSRF posture is the baseline for new HTTP nodes
`core.http.request` blocks loopback/private/link-local/reserved/multicast and
non-http(s) schemes; MiniGoogle `_ALLOWED_SCHEMES = {http, https}` + `_call`
wraps errors into `MiniGoogleError`. New HTTP-facing nodes (NotiFly webhook
recipient validation, NEXUS API calls) must inherit this guard. Note the webhook
channel in NotiFly is by-design open-ended (recipient URL) — a FlowOS→NotiFly call
is fine (FlowOS is the caller), but NEXUS/NotiFly provider URLs must be validated.

### F6 — ROADMAP hygiene
Phase 8.6 items are duplicated and contain typos (`c-redentials`). Cosmetic but
worth cleaning so checklist tracking is accurate.

### F7 — Observability/identity gaps for cross-system tracing
`trace_id` exists in `ExecuteRequest` and NotiFly requests, but nothing propagates
it across systems today (NotiFly accepts `trace_id`; FlowOS does not emit one into
node invocations). A `trace_id`/`execution_id` convention should be set when
building the NotiFly/NEXUS nodes so run-to-notification correlation works.

---

## 5. Integration blueprint (maps to ROADMAP Phase 8.6)

Ordered for minimum blocking; each step lands independently and testable.

1. **Credential pipeline (F1+F2).**
   - Extend `ExecuteRequest` + `NodeContext` with a `credentials: Mapping[str, object]` payload (credential *type → resolved secret*, resolved host-side, never echoed to checkpoints/audit).
   - Add `config["credential"]` naming convention; resolve via `CredentialProvider` in the executor before `_invoke`; pass only the fields the node declares in `required_credentials`.
   - Keep `PlaintextSecretStore` dev-only; enforce Fernet store in prod settings.
   - Tests: unit (resolution + injection + redaction), integration (node receives its credential).
2. **NotiFly nodes** (`examples/notifly_nodes`, SDK plugin like MiniGoogle):
   - `notifly.send` — `{event, template_id, variables, channels, scheduled_at?, idempotency_key?}` → 202; requires `notifly.api_key` credential + `base_url`.
   - `notifly.poll` — `{notification_id}` → waits/polls `GET /v1/notifications/{id}` until terminal (`completed|partial|failed|cancelled`) → `{status, deliveries}`; resumes safely via checkpoints.
   - Optional `notifly.cancel`, `notifly.template_preview`.
   - Wire idempotency key from `execution_id` so retries never duplicate sends.
3. **Pulse nodes** (`examples/pulse_nodes`):
   - `pulse.publish` — `{topic, key, value, headers}` (unary `Publish`; ack = durable append).
   - `pulse.consume` — `{topic, consumer, limit, timeout_ms}` bounded `Subscribe` + `Ack` range; checkpoint the consumed offset in node state.
   - `pulse.create_topic` — `{name, partitions, config}` via `BrokerService`/`AdminService`.
   - gRPC endpoint config `base_url`; no credentials needed in Phase 1 (plaintext broker), reserve for TLS/PLAIN later.
4. **NEXUS integration** (`examples/nexus_nodes` or in-repo):
   - Wrap the NEXUS service boundary: `nexus.ingest`, `nexus.research` (runtime verdict), `nexus.update` (propose verified update).
   - Provider keys come through the credential pipeline (F1); NEXUS stays behind its service boundary — FlowOS never reads NEXUS DBs.
   - Cross-system `trace_id` propagation (F7): FlowOS `execution_id` → NEXUS/NotiFly `trace_id`.
5. **Cross-cutting**: trace_id propagation, docs/ + examples/workflows for each sibling, CI live-integration jobs (mirror the MiniGoogle pattern), ROADMAP cleanup (F6).

**Definition of done per integration:** plugin node(s) + unit tests + live integration test (boot the sibling, run the node against it) + example workflow + docs — matching the MiniGoogle precedent, all green under `ruff`, `mypy --strict`, `pytest`.

---

## 6. Verification commands

- FlowOS: `uv run ruff check .` · `uv run ruff format --check .` · `uv run mypy` · `uv run pytest -n auto` · live: `uv run --package flowforge pytest examples/minigoogle_nodes/tests/test_minigoogle_integration.py -q`
- NotiFly/Pulse/MiniGoogle/NEXUS: run their respective CI/test suites before relying on them in integration tests.

---

## 7. Verified endpoint inventory (appendices)

### FlowOS
| Method | Path | Notes |
|---|---|---|
| POST | `/token`, `/refresh` | auth |
| GET/POST | `/workflows` | CRUD; versions at `/workflows/{id}/versions` |
| GET | `/nodes` | manifests incl. `required_credentials` |
| GET/POST/PUT/DELETE | `/credentials` | secrets masked in reads |
| POST | `/workflows/{id}/runs` | `RunRequest{payload, resume_from}` → `RunRead` |
| POST | `/webhooks/{workflow_id}` | 202, secret header, rate-limited |
| GET | `/audit` | audit trail |
| WS | `/executions/stream` | live events |
| GET | `/health/{live,ready,metrics}` | |

### NotiFly
| Method | Path | Notes |
|---|---|---|
| POST | `/v1/apps` | returns one-time api key |
| POST | `/v1/apps/{id}/api-keys` | rotate/add keys |
| CRUD | `/v1/templates` + `POST /preview` | variables validated at creation |
| POST | `/v1/notifications` | 202, `Idempotency-Key` |
| GET | `/v1/notifications/{id}`, `/deliveries` | poll for completion |
| POST | `/v1/notifications/{id}/cancel` | |
| GET/POST | `/v1/operations/...` | deadletters, retry, audit |
| GET | `/health/{live,ready,metrics}` | |

### Pulse (gRPC)
| Service | RPCs |
|---|---|
| BrokerService | `GetBrokerInfo`, `CreateTopic` |
| AdminService | `Admin`, `ListTopics`, `DeleteTopic` |
| PubSubService | `Publish`, `Subscribe` (stream), `Ack` |

### MiniGoogle (REST, via plugin)
| Method | Path | Node |
|---|---|---|
| POST | `/api/v1/search` | `mini.google.search` |
| GET | `/api/v1/suggest?q=` | `mini.google.suggest` |
| GET | `/api/v1/stats` | `mini.google.stats` |
| POST | `/api/v1/crawl` | `mini.google.crawl` |
