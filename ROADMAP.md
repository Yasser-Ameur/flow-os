# FlowOS Roadmap

This roadmap tracks implementation progress against the phases defined in the
project plan. Completed phases and milestones are marked, upcoming work is
prioritized, and the document stays synchronized with the codebase.

Legend: ✅ done · ⏳ in progress · ⬜ planned

## Phase 0 — Repository

> Foundation: repository, documentation, license, CI skeleton.

- [x] Initialize `flow-os` monorepo and public GitHub repository
- [x] MIT license
- [x] README with project overview and status table
- [x] CONTRIBUTING, CODE_OF_CONDUCT, SECURITY, CHANGELOG
- [x] ROADMAP (this file)
- [x] `.gitignore`
- [x] `chore(repo)` commit history pushed to GitHub
- [x] CI skeleton (GitHub Actions repository verification)

**Status:** ✅ Done

## Phase 1 — Tooling

> Build and quality tooling: lint, typing, testing, Docker, health endpoint.

- [x] uv workspace with `backend` and `sdk` members
- [x] Ruff (format + lint) configuration
- [x] mypy strict configuration
- [x] pytest, pytest-asyncio, coverage configuration
- [x] Frontend scaffold (Vite + React + TypeScript + Tailwind)
- [x] Makefile with common targets
- [x] docker-compose (PostgreSQL, Redis, API) and Dockerfiles
- [x] Health endpoints (liveness/readiness) with tests

**Status:** ✅ Done

## Phase 2 — Domain

> Pure Python domain layer (stdlib only).

- [x] Workflow aggregate with nodes and edges
- [x] Graph validation and cycle detection
- [x] Retry and timeout policies
- [x] Execution state value objects
- [x] User, role, and RBAC models

**Status:** ✅ Done

## Phase 3 — Compiler and engine

> The execution engine: compile once, execute a validated plan.

- [x] Topological ordering and parallel batch planner
- [x] Workflow compiler to `CompiledExecutionPlan`
- [x] Async DAG executor
- [x] Conditional branches (edge conditions)
- [x] Cyclic workflows: statically bounded loops with a declared
      non-convergence policy, and multi-input joins (`all` / `any` / `quorum`)
- [x] Retry, timeouts, cancellation
- [x] Event bus with core execution events
- [x] In-memory checkpoint snapshots and resume-from-snapshot in the executor
- [x] Durable (persisted) execution checkpoints for restart-safe recovery
- [x] Expression and variables engine
- [x] `flowforge-sdk` (`BaseNode`, `NodeContext`, `NodeResult`, manifest)
- [x] Entry-point node registry
- [x] Scheduler (manual, webhook) via `JobQueue` port
- [x] Cron trigger (schedules with a compare-and-swap dispatcher, 0.2.0)
- [x] `JobQueue` port with `MemoryJobQueue`
- [x] Core node types (`core.noop`)

**Status:** ✅ Done

## Phase 4 — Persistence and infrastructure

- [x] SQLAlchemy 2 models
- [x] Alembic migrations
- [x] Repository adapters (`WorkflowRepository`, `ExecutionRepository`,
  `UserRepository`, `CredentialRepository`, `AuditLogRepository`) — in-memory
  and SQL-backed
- [x] `ARQJobQueue` (durable; `MemoryJobQueue` landed in Phase 3)
- [x] Fernet-encrypted secret storage
- [x] JWT (PyJWT) and OAuth2 password-flow authentication, Argon2id password hashing
- [x] RBAC enforcement (workflow, execution, run, node registry, WebSocket stream)
- [x] Admin-seeded user bootstrap (`POST /auth/bootstrap` seeds the admin
  account; `POST /auth/users` is protected behind `user.manage`)
- [x] structlog structured logging (`console`/`json` renderers), Prometheus
  `/metrics`, OpenTelemetry tracing via OTLP/HTTP

**Status:** ✅ Done

## Phase 5 — API

- [x] Auth endpoints
- [x] Workflow CRUD
- [x] Executions and history
- [x] Credentials
- [x] Node registry endpoints
- [x] Webhook trigger endpoints
- [x] WebSocket execution streaming
- [x] Audit logs
- [x] Rate limiting

**Status:** ✅ Done

## Phase 6 — Frontend

- [x] Authentication flow and token store
- [x] API client and Zustand stores
- [x] Workflow list page
- [x] React Flow graph editor
- [x] Monaco editor node configuration
- [x] Live execution viewer (WebSocket)
- [x] Credentials manager
- [x] Settings and RBAC-aware UI
- [x] Bundled core node types: constant, delay, HTTP request, template,
      condition, and fail (registered alongside `core.noop`)
- [x] Run-with-payload execution from the editor
- [x] Per-node output display in the execution viewer

**Status:** ✅ Done

## Phase 7 — Documentation, examples, release

- [x] Architecture diagrams and guide
- [x] Database schema reference
- [x] Execution engine guide
- [x] Plugin SDK guide
- [x] API reference
- [x] Deployment guide
- [x] Developer guide
- [x] Sample workflows and reference plugin
- [x] Finalize README
- [x] Cut `v0.1.0`

**Status:** ✅ Done

## Phase 8 — Production hardening

> What a self-hoster expects on day one, measured against n8n.

- [x] Cron schedules with timezone, missed-fire policy, multi-replica safety
- [x] `core.wait` with resume, deadline, resume token, cancel of a paused run
- [x] Error workflows
- [x] Execution retention by age and count
- [x] Execution provenance (`trigger`, `payload`)
- [x] OAuth2 client credentials
- [x] Redis-backed rate limiting across replicas
- [x] Separate worker service, real readiness probe, one-command compose
- [x] Durable `cancel_requested` for a job whose worker died (0.3.0)
- [x] Sub-workflows (0.3.0)
- [x] OAuth2 authorization-code grant (0.3.0)
- [x] Wait node form mode (0.3.0)
- [x] Real PostgreSQL and Redis in CI (0.3.0)
- [x] First connectors: SMTP email, Set, credentials on HTTP request (0.3.0)
- [x] Declarative connectors: Slack, Discord, Telegram, GitHub, GitLab, SendGrid, Stripe (0.4.0)
- [x] Wait node modes: webhook, form, interval, at (0.4.0)
- [x] Browser end-to-end suite and fault injection in CI (0.4.0)
- [x] SSRF guard pins resolved addresses (0.4.0)

**Status:** ✅ Done across 0.2.0, 0.3.0 and 0.4.0.

## Milestones

| Milestone | Target     | Phases     |
| --------- | ---------- | ---------- |
| v0.1.0    | 2026-08-08 | 0–7        |
| v0.2.0    | 2026-09-02 | 8          |
| v0.3.0    | 2026-09-02 | 8          |
| v0.4.0    | 2026-09-02 | 8          |

## Contributing to the roadmap

Open an issue or pull request to propose changes. Roadmap updates land in the
same commit as the feature they describe so the document never drifts.
